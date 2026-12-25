# xdn-core

[English](README.md)

Rust + **Sans I/O** (`str0m`) で構築した、サービス非依存の **超低遅延（<250 ms）Origin → Edge 動的ファンアウト＆多段 PLI 集約エンジン** です。

Red5 Pro の本質的な強みである「XDN（Origin → Edge の動的ファンアウト）」と「上流キーフレーム要求（PLI）の集約」を、JVM の起動・GC スパイクのない軽量な Rust ワークスペースとして再発明しています。

---

## 設計の柱

1. **純 Sans I/O コア（`core-router`）**：ソケット・HTTP・非同期ランタイム・`str0m` への依存を一切持たず、すべての状態遷移を `(入力, now: Instant) -> Action` で完結させています。1 万人 PLI バーストやパケット欠損を決定的な単体テストで数ミリ秒で検証できます。
2. **特定サービスからの分離**：部屋・席・ユーザー認証・課金といった業務概念はコアに含めず、不透明な `StreamId`・`Target`・参照カウント共有の `Bytes` のみを扱います。
3. **2 段 PLI / FIR 集約**：Edge と Origin の両方に同じ `PliAggregator` を差し込み、視聴者数や Edge 台数が増えても配信元へ飛ぶ PLI をクールダウン間隔あたり最大 1 本へ抑え込みます。キーフレーム到着時は不要な追い PLI を自動キャンセルします。
4. **MTU 対応の軽量 UDP リレー**：1,200 バイトを超えるキーフレームを 28 バイト固定ヘッダで分割送信し、Edge 側で順不同・重複を吸収しつつ再組立します。欠損タイムアウト時は影響ストリームを返却し、自動で PLI 復旧へ繋げます。
5. **軽量ビルド構成**：`str0m` の `rust-crypto` フィーチャ（`default-features = false, features = ["rust-crypto"]`）を採用しており、Linux 環境では `cmake` や `openssl-dev` なしでビルドできます。

詳細は [docs/architecture.md](docs/architecture.md) を参照してください。

---

## ワークスペース構成

```text
xdn-core/
├── Cargo.toml
├── README.md                 # 英語版 README
├── README.ja.md              # 日本語版 README（本ファイル）
├── docs/
│   └── architecture.md       # 層境界・28B/9B リレー電文仕様
├── web/
│   ├── whip-test.html        # ブラウザ単体で配信できる WHIP テスト送信ページ（OBS 不要）
│   └── whep-test.html        # 統計表示付き WHEP テスト視聴ページ
└── crates/
    ├── core-router/          # 純 Sans I/O コア（依存: bytes のみ）: pli / router / relay / metrics
    ├── node-kit/             # 共通 I/O & WebRTC 層: 最小 HTTP WHIP/WHEP + str0m コーデック固定
    ├── origin-node/          # WHIP 受信 -> MTU 分割 UDP リレー -> Edge 群 + 2 段目 PLI 集約
    └── edge-node/            # UDP リレー再組立 -> WHEP 視聴者ファンアウト + 1 段目 PLI 集約
```

---

## クイックスタート

### 1. ビルド＆全テスト（単体テスト＋実 WebRTC E2E テスト）

Rust 1.89+（Edition 2024）が必要です。

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

> **WSL2 でのヒント**：リポジトリが `/mnt/d/` 配下にある場合は、Linux 側にビルドキャッシュを逃がすと高速です。
> ```bash
> export PATH="$HOME/.cargo/bin:$PATH"
> export CARGO_TARGET_DIR="$HOME/.cache/cargo-target/xdn-core"
> cargo test --workspace
> ```

### 2. ローカルで Origin / Edge を起動

1 コマンドで両方まとめて起動（`Ctrl+C` で両方停止）：
```bash
bash scripts/run-local.sh
```

（別々のターミナルで `cargo run -p origin-node` / `cargo run -p edge-node` として起動することもできます）

稼働中メトリクス（JSON）の確認：
- `curl http://127.0.0.1:8080/metrics`
- `curl http://127.0.0.1:8081/metrics`

> **WSL2 Mirrored モードでの補足**：通常の Linux サーバ / EC2 / VPS ではそのまま動作します。WSL2（Mirrored モード）内で Rust ノードを動かしつつ Windows 側 Chrome から視聴する場合は、LAN IP 宛の返信が Linux カーネル内で折り返される仕様を避けるため、Windows 側で `node scripts/wsl-win-udp-bridge.mjs` を併用し、WSL2 側を `XDN_ORIGIN_INGEST_UDP=127.0.0.1:20000 XDN_ORIGIN_PUBLIC_UDP=<LAN_IP>:10000 XDN_EDGE_VIEWER_UDP=127.0.0.1:21000 XDN_EDGE_PUBLIC_UDP=<LAN_IP>:11000 bash scripts/run-local.sh` で起動してください。

### 3. ブラウザまたは OBS Studio で疎通確認

**方法 A：ブラウザだけで試す（OBS 不要）**
1. Chrome / Edge で `http://127.0.0.1:8080/` を開き **Start Publishing**（`POST /whip/1`）。
2. 別タブで `http://127.0.0.1:8081/` を開き **Connect**（`POST /whep/1`）。

**方法 B：OBS Studio（WHIP）から配信する**
1. 「設定」→「配信」：サービス = `WHIP`、サーバー = `http://127.0.0.1:8080/whip/1`。
2. 「設定」→「出力（詳細）」：エンコーダ = `x264`、CBR 2500 Kbps、キーフレーム間隔 = `1 秒`、プロファイル = `baseline`、チューン = `zerolatency`。
3. ブラウザで `web/whep-test.html` を開いて **Connect**。

---

## Docker イメージ化＆他サービスからの利用

単一のマルチステージ `distroless` イメージ（約 `38 MB`・non-root）に `origin-node` と `edge-node` の両バイナリを同梱しており、起動コマンド（`origin-node` / `edge-node`）で役割を切り替えます：

```bash
# 単一イメージをビルドして 3 コンテナ動的クラスタ（origin + edge-1 + edge-2）を起動
docker compose up --build -d

# 外部サービス目線の連携デモ（自動登録確認・最小負荷ルーティング・DataChannel 注入）
bash examples/external-service-demo.sh

# 自動フェイルオーバー確認（5 秒後に edge-2 が自動退去）
docker compose stop edge-2

# 停止・クリーンアップ
docker compose down
```

他サービス（別コンテナや Web アプリバックエンド）からは、同じ Docker ネットワーク経由で HTTP API だけで連携できます：
- `GET http://origin:8080/control/route/{stream_id}`：視聴者を振り分ける最小負荷 Edge の `whep_endpoint` を取得
- `POST http://origin:8080/control/streams/{stream_id}/data`：視聴者の WebRTC DataChannel へ映像同期イベントを注入

## 動的制御プレーン（Stream Manager 相当の最小 API）

`origin-node` はクラウド非依存の最小制御 API を提供します（`XDN_BEARER_TOKEN` 設定時は Bearer 認証必須）：

| メソッド & パス | 役割 |
|---|---|
| `GET /control/edges` | 登録済み Edge 一覧・視聴者数・総キャパシティ・`scale_out_needed` 判定を返却 |
| `POST /control/edges` | Edge を動的登録/更新（`edge_id`, `relay_addr`, `whep_url`, `max_viewers`）し、配信中ストリームへ即接続 |
| `POST /control/edges/{id}/heartbeat` | HTTP 経由のハートビート＆負荷更新（通常の 13B UDP ハートビート `0x03` に加えて利用可） |
| `DELETE /control/edges/{id}` | Edge を安全に解除し、`ForwardTable` から切り離し |
| `GET /control/route/{stream_id}` | 最も負荷率の低い Edge の `whep_endpoint` を返却（空きなし時は `503`） |
| `POST /control/streams/{stream_id}/data` | 全 Edge 経由で視聴者の DataChannel へ映像同期イベント（`{"label":"events","data":"..."}`）をブロードキャスト |

## 環境変数（すべて省略可）

| ノード | 変数名 | デフォルト値 |
|---|---|---|
| `origin-node` | `XDN_ORIGIN_HTTP` | `127.0.0.1:8080` |
| `origin-node` | `XDN_ORIGIN_INGEST_UDP` | `0.0.0.0:10000` |
| `origin-node` | `XDN_ORIGIN_PUBLIC_UDP` | LAN IPv4 自動検出 |
| `origin-node` | `XDN_ORIGIN_RELAY_UDP` | `127.0.0.1:10001` |
| `origin-node` | `XDN_EDGE_ADDR` | `127.0.0.1:11001`（複数 Edge はカンマ区切り、`none` で完全動的モード） |
| `origin-node` | `XDN_EDGE_HEARTBEAT_TIMEOUT_MS` | `10000` |
| `origin-node` | `XDN_SCALE_OUT_THRESHOLD` | `60`（%） |
| `edge-node` | `XDN_EDGE_ID` | `1` |
| `edge-node` | `XDN_EDGE_HTTP` | `127.0.0.1:8081` |
| `edge-node` | `XDN_EDGE_VIEWER_UDP` | `0.0.0.0:11000` |
| `edge-node` | `XDN_EDGE_PUBLIC_UDP` | LAN IPv4 自動検出 |
| `edge-node` | `XDN_EDGE_RELAY_UDP` | `127.0.0.1:11001` |
| `edge-node` | `XDN_ORIGIN_RELAY_ADDR` | `127.0.0.1:10001` |
| `edge-node` | `XDN_ORIGIN_CONTROL_HTTP` | 未設定（例 `127.0.0.1:8080` で起動時に自動登録） |
| `edge-node` | `XDN_EDGE_PUBLIC_WHEP_URL` | `http://<http_bind>` |
| `edge-node` | `XDN_EDGE_MAX_VIEWERS` | `500` |
| `edge-node` | `XDN_HEARTBEAT_INTERVAL_MS` | `2000` |
| 共通 | `XDN_BEARER_TOKEN` | 未設定（認証なし） |
| 共通 | `XDN_DEBUG` | 未設定（`1` で ICE/UDP 詳細ログ） |

---

## ロードマップ

- [x] **Step 0**：ワークスペース雛形・設計仕様書
- [x] **Step 1**：純 Sans I/O `core-router`（`pli` / `router` / `relay` / `metrics`）＋決定的単体テスト
- [x] **Step 2**：`node-kit`（HTTP WHIP/WHEP＋`str0m` 固定コーデック）、`origin-node` ↔ `edge-node`、ブラウザ検証ページ、実 WebRTC E2E 結合テスト
- [x] **Step 3-1**：動的制御プレーン（`EdgeRegistry`・`/control/edges`・`/control/route/{id}`・13B UDP ハートビート＆失効自動退去）
- [x] **Step 3-2**：映像同期 WebRTC DataChannel ファンアウト（`0x04` 分割リレー・配信元 DC＋`POST /control/streams/{id}/data` サーバ注入）
- [x] **Step 3-3**：`mio` / `epoll` イベント駆動ループ化（固定 sleep 廃止・待機 CPU 0%・最短タイマー起床）

## ライセンス

[MIT](https://opensource.org/licenses/MIT) または [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) のデュアルライセンス。
