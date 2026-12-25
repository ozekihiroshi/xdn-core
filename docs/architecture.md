# xdn-core アーキテクチャ仕様

## 1. 目的とスコープ

従来の CDN（HLS 等）の秒単位遅延では届かない **250ms 未満の超低遅延配信** を、JVM / GC スパイクのない Rust + Sans I/O 設計で最小構成から構築する。

本コアが担う責務は以下に限定する。
1. **動的ファンアウト**：1 本の入力ストリームを複数のローカル視聴者および下流 Edge へゼロコピー寄り（`Bytes` 参照カウント共有）で複製する。
2. **多段 PLI / FIR 集約**：視聴者や下流 Edge からのキーフレーム要求（PLI / FIR）をクールダウン間隔で束ね、上流へ最大 1 本に抑制する。
3. **MTU 超過フレームの UDP 分割・再組立**：実ネットワーク（MTU ≒ 1,200B）を越えるキーフレームを分割送信し、Edge 側で順不同・重複・タイムアウト欠損を処理する。
4. **型安全な観測点**：配信品質の劣化原因を外から即座に追えるカウンタ・ゲージ（`CoreMetrics`）を提供する。

---

## 2. レイヤー境界（4つの設計原則）

```text
+---------------------------------------------------------------+
| Application / Control Plane (Game City 等・外部リポジトリ)     |
|  認証 / 招待リンク / 部屋・席の対応 / 視聴権限 / 課金          |
+-------------------------------+-------------------------------+
                                | subscribe / unsubscribe / token hook / metrics
                                v
+---------------------------------------------------------------+
| Node Runtime & I/O Layer (Step 2: node-kit / origin / edge)   |
|  UdpSocket / TcpListener (WHIP/WHEP) / str0m::Rtc / mio loop  |
+-------------------------------+-------------------------------+
                                | (event, now: Instant) -> Action
                                v
+---------------------------------------------------------------+
| core-router (純 Sans I/O クレート / 依存: bytes のみ)          |
|  - pli.rs     : PliAggregator (クールダウン集約・KF キャンセル) |
|  - router.rs  : ForwardTable (StreamId -> Target ファンアウト) |
|  - relay.rs   : 28B/9B UDP リレー電文の分割・再組立・期限破棄   |
|  - metrics.rs : CoreMetrics スナップショット                   |
+---------------------------------------------------------------+
```

### 原則
1. **不透明な識別子**：`core-router` が扱うのは `StreamId(u64)`、`ViewerId(u64)`、`EdgeId(u32)`、`Bytes` のみ。
2. **制御の分離**：誰がどのストリームを見られるかは外側が判定し、`ForwardTable::subscribe` / `unsubscribe` を呼ぶだけにする。
3. **純 Sans I/O 契約**：`core-router` 内にソケット・HTTP・設定ファイル・非同期ランタイム・`str0m` を入れない。時刻はすべて `now: Instant` として引数注入する。
4. **観測可能性の組み込み**：PLI 抑制率・欠損破棄・現在ストリーム数／宛先数を常にスナップショット取得できる。

---

## 3. ノード間リレー電文仕様（UDP）

Origin ↔ Edge 間はブラウザ互換の重いネゴシエーションを避け、固定ヘッダの軽量 UDP データグラムで中継する。

### 3.1 Edge → Origin：PLI 要求（固定 9 バイト）

| Offset | Size | Field | 説明 |
|---|---|---|---|
| 0 | 1B | `type` | `0x01` (`RELAY_TYPE_PLI`) |
| 1 | 8B | `stream_id` | `u64` big-endian |

### 3.2 Origin → Edge：メディアフラグメント（ヘッダ 28B + ペイロード最大 1,172B = 最大 1,200B）

| Offset | Size | Field | 説明 |
|---|---|---|---|
| 0 | 1B | `type` | `0x02` (`RELAY_TYPE_MEDIA`) |
| 1 | 1B | `flags` | `bit0 (0x01)`: `is_keyframe`, `bit1 (0x02)`: `is_video` (`0` = audio) |
| 2 | 8B | `stream_id` | `u64` big-endian |
| 10 | 8B | `rtp_ts` | `u64` big-endian（`MediaTime` の分子） |
| 18 | 4B | `clock_rate` | `u32` big-endian（映像 `90_000` / Opus `48_000` 等） |
| 22 | 4B | `frame_seq` | `u32` big-endian（ストリーム内単調増加フレーム番号） |
| 26 | 1B | `frag_idx` | `u8` (`0 .. frag_cnt`) |
| 27 | 1B | `frag_cnt` | `u8` (`1 ..= 255`) |
| 28 | `<= 1172B` | `chunk` | 分割済みフレームデータ |

- **単一パケット高速パス**：`frag_cnt == 1` のフレーム（音声・小型 P フレーム）は `FrameReassembler` のインフライトマップを確保せず即座に `ReassembledFrame` を返す。
- **サイズ上限**：`255 * 1,172 = 298,860 bytes` を超えるフレームは暗黙切り捨てせず `FragmentError::FrameTooLarge` を返す。
- **欠損自動回復**：`FrameReassembler::evict_expired(now)` は破棄したフレームの `EvictedFrame { stream, frame_seq, is_video, is_keyframe }` を返す。Edge は `is_video == true` の破棄を検知したら `PliAggregator::on_pli_request(stream, now)` に流し、次のキーフレームで自動復帰する。

### 3.3 Edge → Origin：ハートビート（固定 13 バイト）

| Offset | Size | Field | 説明 |
|---|---|---|---|
| 0 | 1B | `type` | `0x03` (`RELAY_TYPE_HEARTBEAT`) |
| 1 | 4B | `edge_id` | `u32` big-endian |
| 5 | 4B | `active_viewers` | `u32` big-endian（現在の視聴者数） |
| 9 | 4B | `max_viewers` | `u32` big-endian（Edge の最大収容数） |

- `POST /control/edges` で動的登録された Edge は定期的に 13B UDP ハートビートを送信し、`edge_heartbeat_timeout`（既定 10 秒）を超過すると `EdgeRegistry::evict_expired` により `ForwardTable` から自動切り離しされる。

### 3.4 Origin → Edge：DataChannel フラグメント（ヘッダ 16B + ペイロード最大 1,184B = 最大 1,200B）

| Offset | Size | Field | 説明 |
|---|---|---|---|
| 0 | 1B | `type` | `0x04` (`RELAY_TYPE_DATA`) |
| 1 | 1B | `flags` | `bit0 (0x01)`: `is_binary`（`0` = UTF-8 text、`1` = binary） |
| 2 | 8B | `stream_id` | `u64` big-endian |
| 10 | 4B | `msg_seq` | `u32` big-endian |
| 14 | 1B | `frag_idx` | `u8` (`0 .. frag_cnt`) |
| 15 | 1B | `frag_cnt` | `u8` (`1 ..= 255`) |
| 16 | `<= 1184B` | `chunk` | `[label_len (2B BE)][label UTF-8][payload]` の分割断片 |

- 映像・音声と同一の UDP リレー経路を流れるため、別経路の WebSocket と比べて時刻ズレが起きにくい。
- 配信元の WebRTC DataChannel だけでなく、OBS 配信時にも外部バックエンドから `POST /control/streams/{stream_id}/data` で同期イベントを注入できる。

---

## 4. 2 段 PLI 集約の動作契約

`PliAggregator` は Edge と Origin の両方に同じ型で配置する。

1. **初回要求**：クールダウン外であれば即座に `UpstreamAction::EmitPli { stream }` を返す。
2. **クールダウン中のバースト**：`min_interval` 未満の追加要求はすべて `UpstreamAction::Suppress` とし、`pending = true` を立てる。
3. **満了時トレーリング送信**：`poll_timeout(now)` が `min_interval` 到達を検知したら、溜まった全要求を **1 本だけ** `EmitPli` として吐き出す。
4. **キーフレーム到着によるキャンセル**：`on_keyframe_arrived(stream, now)` が呼ばれたら `pending` を降ろしクールダウン起点を更新して、不要な追い PLI を防ぐ。
5. **最短起床時刻**：`next_timeout()` が保留中スロットの最短期限を返すため、実行ループはビジーウェイトせずに待機できる。

---

## 5. Step 2（`str0m` 統合）で採用した設計判断

Step 2 で `crates/node-kit`（最小 HTTP/1.1 WHIP/WHEP サーバ＋`str0m` 固定コーデックビルダー＋Annex-B H.264 キーフレーム判定）および `origin-node` / `edge-node` を実装する際、以下を組み込んでいる。

1. **映像・音声の `Mid` と `Pt` を分離管理**
   - `ViewerSession` で `video: Option<(Mid, Pt)>` と `audio: Option<(Mid, Pt)>` を別々に保持し、マルチトラック SDP Offer で上書きされないようにした。
2. **未知 `SocketAddr` からの初回 STUN パケット解決**
   - 未知送信元から UDP パケットが届いた際に各セッションの `rtc.accepts(&input)` を照合して `addr_to_stream` / `addr_to_viewer` に自動登録する。
3. **単一 H.264 プロファイルへの厳密固定**
   - `str0m` の `enable_h264(true)` は複数のプロファイル（`42001f`, `42e01f`, `4d001f`, `64001f` 等）を一括追加するため、`codec_config().add_h264(108, Some(109), true, 0x42e01f)` で Constrained Baseline `42e01f` + `packetization-mode=1` の 1 種に厳密固定している。
4. **軽量暗号バックエンド（`rust-crypto`）**
   - `str0m = { version = "0.26", default-features = false, features = ["rust-crypto"] }` を採用し、`cmake` / `openssl-dev` なしで Linux 環境で単一バイナリをビルドできる構成とした。
5. **ローカル検証エンドポイント**
   - Origin WHIP: `POST http://127.0.0.1:8080/whip/{stream_id}`（メトリクス: `GET /metrics`）
   - Edge WHEP: `POST http://127.0.0.1:8081/whep/{stream_id}`（メトリクス: `GET /metrics`）
