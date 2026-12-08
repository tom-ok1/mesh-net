# 計画：ノードの状態を引く口と、実行中に調べる CLI

この計画は、リンク、経路、LSDB、接続候補を値で返す口を `Messaging` に足し、meshd の gRPC と CLI から JSON で読めるようにします。あわせて、実行中の meshd からログを引く口を足します。読み手は AI エージェントと人の両方です。エージェントは `meshd <問い> --json` を一回ずつ実行して調べます。

このファイルはレビュー用の下書きです。コミットしません。採用した内容はコミットメッセージと PR に書きます。

## 前提と着手条件

- 作業ツリーに未コミットの変更が 45 ファイルあります（discovery から peering への改名、`node/adjacency.rs` の追加）。U1 が触る `node.rs`、`peering.rs`、`runtime.rs` はすべてその中にあります。U1 はこの変更が main に入ってから始めます。
- この計画の型とファイル名は、その未コミットの状態を読んで決めました。
- ソケットを開くテストはサンドボックス内で EPERM になります。`cargo xtask check` と live の確認はサンドボックスの外で実行します。

## 範囲

調査記事の「次の一手」と、今回の追加要件（CLI から実行中に調べる）を並べて、入れるものと入れないものを分けました。

| 項目 | 扱い | 理由 |
| --- | --- | --- |
| リンクと経路と LSDB を値で返す口 | 入れる（U1、U2） | 他のすべての土台。中身はノードの中にすでにある |
| LSDB のダイジェスト | 入れる（U1） | 複数ノードの一致を、中身を集めずに比べられる |
| meshd の gRPC と CLI | 入れる（U3、U4） | エージェントが使う口そのもの |
| 実行中のログを引く口 | 入れる（U5） | 「いま何が起きているか」は状態ダンプでは分からない |
| イベント名とカウンタの一覧、ターゲット名の明示 | 入れる（U6） | U5 のフィルタは名前を指定する。名前が契約になる |
| エージェント向けの手順書 | 入れる（U7） | 五つの問いとコマンドの対応を一か所に置く |
| 時間の分布（ヒストグラム） | 入れない | リンクの RTT は U2 で現在値が取れる。要求の所要時間は U5 のスパンで読める。分布の集計は受け皿の仕事 |
| ping と traceroute | 入れない | フレームの追加が要る。別の設計として扱う |
| メッシュ越しに他ノードの状態を読む | 入れない | 記事の結論どおり、値が取れればアプリケーションがエンティティで流せる |
| `/metrics`、exporter、メトリクス変換クレート | 入れない | R-019 の趣旨に反する |
| 利用者側の見本（examples） | 後回し | U1 から U5 の値が固まってから書く |

## 着地順と依存

```
未コミットの peering 変更が main に入る
  └─ U1  model と messaging-proto と messaging-runtime：状態を引く口
       ├─ U2  messaging-link と各リンク実装：リンクの計測値
       └─ U3  coordination-node と mesh.proto と meshd の service：gRPC
            └─ U4  meshd の CLI：問いごとのコマンドと --json
                 └─ U5  meshd：ログを引く口（WatchLog と meshd logs）
                      └─ U6  ターゲット名の明示と、イベント一覧
                           └─ U7  エージェント向けの手順書
```

- U2 と U3 は触るファイルが重ならないので並行できます。U4 は U2 を待ちません。U2 が入る前は RTT の欄が空で出るだけです。
- U5 は機能としては U1 から U4 に依存しません。`mesh.proto`、`cli.rs`、`service.rs` を U3、U4 と共有するので、順に並べます。
- 操作感を変えるのは U4 と U5 です。この二つはマージ前にレビューを待ちます。

## データの形

U1 で `model` に足す値です。すべて素の値で、フレームも `LinkId` 型も持ち込みません。時刻は載せず、経過時間で表します。ノードごとに時計がずれるからです。

```rust
pub struct LinkInfo {
    pub link: u64,
    pub peer: NodeId,
    pub origin: LinkOrigin,          // Accepted | DialedStatic | DialedDiscovered
    pub attachment: Option<u32>,
    pub heard: bool,
    pub two_way: bool,
    pub up_for: Duration,
    pub heard_ago: Option<Duration>,
    pub queued_frames: u64,
    pub queued_bytes: u64,
    pub transport: Option<LinkSample>, // U2 までは None
}

pub struct LinkSample {              // U2
    pub rtt: Duration,
    pub sent_packets: u64,
    pub lost_packets: u64,
    pub congestion_window: u64,
    pub mtu: u64,
}

pub struct Route { pub dst: NodeId, pub via: NodeId, pub link: u64 }

pub struct LinkStateRecord {
    pub origin: NodeId,
    pub seq: u64,
    pub run: u64,
    pub neighbors: Vec<NodeId>,
    pub subscriptions: Vec<Pattern>,
    pub age: Duration,
}

pub struct PeerCandidate {           // 「なぜ繋がらないか」に答える
    pub peer: Option<NodeId>,        // 静的な宛先は None のことがある
    pub source: CandidateSource,     // Static { index } | Discovered { attachment }
    pub state: CandidateState,       // Linked | Dialing | Waiting { retry_in } | NotSelected
    pub failures: u64,
}
```

`Messaging` には問いごとに一つずつ取得を足します。払うのは聞かれた分だけです。

```rust
fn links(&self) -> Vec<LinkInfo>;
fn routes(&self) -> Vec<Route>;
fn link_state(&self) -> Vec<LinkStateRecord>;
fn peering(&self) -> Vec<PeerCandidate>;
```

`Status` には `link_state_digest: u64` を一つ足します。LSDB の `(origin, seq, run)` を origin の順に並べたハッシュです。二つのノードでこの値が同じなら、二つの LSDB は同じ版です。

リンクの計測値は、リンク契約の側に小さな trait を足して取ります。`sender` は書き込みタスクに移るので、`status()` と同じ同期の読み取りから届く別の口が要ります。

```rust
// messaging-link（依存ゼロのまま）
pub trait LinkProbe: Send + Sync + 'static {
    fn sample(&self) -> LinkSample;
}
pub struct Link<S, R> { /* 既存 */ pub probe: Option<Box<dyn LinkProbe>> }
```

quinn の `Connection` は clone でき、`rtt()` と `stats()` は同期です（`messaging-link-quinn/src/lib.rs` の 279 行と 392 行ですでに使っています）。probe は `Connection` の clone を一つ持つだけです。

## U1：状態を引く口

- [ ] 依存：未コミットの peering 変更が main にある
- [ ] 触るファイル：`model/model/src/messaging.rs`、`model/model/src/lib.rs`、`messaging/messaging-proto/src/node.rs`、`messaging/messaging-proto/src/node/adjacency.rs`、`messaging/messaging-proto/src/peering.rs`、`messaging/messaging-proto/src/peering/connections.rs`、`messaging/messaging-runtime/src/runtime.rs`、`messaging/messaging-sim/src/lib.rs`、`Messaging` を実装するテスト用の型すべて
- [ ] 変更：上の四つの取得と `link_state_digest` を足す。純粋な層は `Node` と `Peering` から値を返す。runtime は `Attached` が持つ送信待ちと起源を足して `model` の値に写す
- [ ] 見える結果：シミュレータとメモリリンクのテストで、ノードごとのリンク、次ホップ、LSDB、接続候補が値で読める
- [ ] unit：messaging-sim のテスト。三ノードの直線で、端のノードの `routes()` が反対の端へ中央経由を返す。収束後は全ノードの `link_state_digest` が一致する。一本切ると、切れた側の `links()` から消え、LSDB が入れ替わるまでダイジェストがずれる。到達できない宛先を持つノードの `peering()` が `Waiting` と失敗回数を返す
- [ ] live：messaging-runtime の `tests/memory.rs` で、実際のタスクとメモリリンクの上の二ノードが互いを `links()` に `two_way: true` で返す。片方を落とすと、決めた時間内に相手の `links()` が空になる
- [ ] perf：指標は 100 ノードのシミュレーションでの `status()` 一回の所要時間。U1 の前に main で測って基準にする。`link_state_digest` を足した後に 2 倍を超えたら不合格。その場合はダイジェストを LSDB の更新時に計算して持つ形に変える

## U2：リンクの計測値

- [ ] 依存：U1
- [ ] 触るファイル：`messaging/messaging-link/src/lib.rs`、`messaging/messaging-link-quinn/src/lib.rs`、`messaging/messaging-link-memory/src/lib.rs`、`messaging/messaging-link-tls/src/secured.rs`、`messaging/messaging-runtime/src/runtime.rs`、`messaging/messaging-node/tests/custom_link.rs`
- [ ] 変更：`LinkProbe` と `Link.probe` を足す。quinn は `Connection` から答える。メモリリンクとリンクを自作する利用者は `None` でよい。runtime は `links()` のときだけ `sample()` を呼ぶ
- [ ] 見える結果：QUIC のリンクで `LinkInfo.transport` に RTT、損失、輻輳ウィンドウが入る
- [ ] unit：`messaging-link/tests/examples.rs` に、probe を持たないリンクが契約を満たす例を足す
- [ ] live：`messaging-link-quinn/tests/loopback.rs` で、ループバックの二端点の `sample().rtt` が 0 より大きく 100 ms 未満。データを流した後に `sent_packets` が増える
- [ ] perf：指標は `links()` 一回の所要時間。リンク 16 本のノードで 1 ms を超えたら不合格。`stats()` は接続の状態のロックを取るので、定期的には呼ばず問い合わせ時だけ呼ぶ

## U3：gRPC

- [ ] 依存：U1
- [ ] 触るファイル：`coordination/coordination-node/src/lib.rs`、`api/api-grpc/proto/mesh/v1/mesh.proto`、`api/meshd/src/service.rs`、`api/meshd/src/convert.rs`、`clients/python` の生成物
- [ ] 変更：`CoordinationHandle` に `links()`、`routes()`、`link_state()`、`peering()` を足す。`mesh.proto` に `ListLinks`、`ListRoutes`、`GetLinkState`、`ListPeerCandidates` を足し、`NodeStatus` に `link_state_digest` を足す。経過時間は `google.protobuf.Duration` ではなくミリ秒の整数にする（既存の欄に合わせる）
- [ ] 見える結果：どの言語のクライアントからも四つの問いを呼べる
- [ ] unit：`convert.rs` の写しのテスト
- [ ] live：`api/meshd/tests/two_nodes.rs` で、二つの meshd が繋がった後に `ListLinks` が相手を返し、`ListRoutes` が相手への経路を返し、二つのノードの `link_state_digest` が一致する
- [ ] perf：該当なし。新しい呼び出しは問い合わせ時だけ動き、定常の経路を変えない。その根拠として、呼ばないときに動く処理が増えていないことを diff で確認する

## U4：meshd の CLI（レビュー待ち）

- [ ] 依存：U3
- [ ] 触るファイル：`api/meshd/src/cli.rs`、`api/meshd/src/main.rs`、`api/meshd/src/status.rs`、新しい `api/meshd/src/inspect.rs`、`api/meshd/Cargo.toml`（`serde_json` を直接の依存にする）、`api/meshd/tests/operator.rs`、`api/meshd/tests/cli.rs`
- [ ] 変更：次のコマンドを足す。すべて `--socket` か `--config` でノードを選び、`--json` を受ける

| コマンド | 答える問い |
| --- | --- |
| `meshd status [--json]` | ノードの要約、カウンタ、LSDB のダイジェスト |
| `meshd links [--json]` | 誰とつながっているか。リンクごとの状態と計測値 |
| `meshd routes [--json]` | どこへ届くと信じているか。宛先ごとの次ホップ |
| `meshd lsdb [--json]` | 各ノードの広告。隣接、購読、seq、run、経過時間 |
| `meshd peers [--json]` | なぜ繋がる、または繋がらないか。接続候補と再試行までの時間 |
| `meshd dump` | 上の五つを一つの JSON にまとめる。不具合報告に貼る用 |

エージェント向けの決めごとは次のとおりです。

1. JSON の欄の名前は `mesh.proto` の欄の名前と同じにする。契約は一つだけにする。
2. 出力は標準出力に JSON 一個だけ。失敗は標準エラーに一行と、0 以外の終了コード。
3. 対話、ページャ、色は持たない。どのコマンドも 5 秒以内に終わるか失敗する（既存の `ANSWERS_WITHIN`）。
4. 文字の出力は人向けで、形を約束しない。機械は `--json` を使う。`meshd help` にそう書く。

- [ ] 見える結果：動いている meshd に対して、エージェントが五つの問いを一回ずつ実行して答えを得る
- [ ] unit：`cli.rs` の引数解析のテスト。`inspect.rs` の JSON の欄の名前を固定するテスト
- [ ] live：`operator.rs` に足す。二つの meshd を設定ファイルだけで起動する。`meshd links --json` の出力を JSON として読み、相手の id、`two_way: true`、`rtt_ms` が null でないことを確かめる。片方を止め、相手の `meshd routes --json` から宛先が消え、`meshd peers --json` が `waiting` と `retry_in_ms` を返すことを確かめる
- [ ] perf：該当なし。CLI は一回呼んで終わる。5 秒の上限を live のテストが兼ねる

## U5：ログを引く口（レビュー待ち）

- [ ] 依存：U4（ファイルの共有のため）
- [ ] 触るファイル：`api/api-grpc/proto/mesh/v1/mesh.proto`、`api/meshd/src/main.rs`、新しい `api/meshd/src/tap.rs`、`api/meshd/src/service.rs`、`api/meshd/src/cli.rs`、`api/meshd/tests/logs.rs`
- [ ] 変更：meshd の subscriber に層を一つ足す。`WatchLog(filter, recent)` はサーバーストリームで、クライアントが繋いでいる間だけ、そのクライアントのフィルタに合うイベントを JSON で流す。切れたら元に戻る。CLI は `meshd logs --filter 'messaging_runtime=debug' [--for 10s] [--recent 200] [--json]`

設計の要点は三つです。

1. フィルタは接続が持つ。ノードに「いまのログ水準」という状態を作らない。エージェントが途中で落ちても、DEBUG が出しっぱなしになることがない。
2. stderr の層は自分のフィルタを層ごとに持つ形に変える。tap が DEBUG を見ている間も、stderr の出力は変わらない。
3. 直近の INFO 以上を固定長（1024 件）で持つ。`--recent N` はそこから返す。繋ぐ前に起きたリンクの上下や理由付きのドロップを、後から読める。

`--for` は必須にはしませんが、エージェント向けの手順書では必ず付けさせます。付けないと流れ続け、エージェントの一回の実行が終わりません。

- [ ] 見える結果：再起動も設定変更もせずに、動いているノードの DEBUG を一時的に読める
- [ ] unit：`tap.rs` のテスト。誰も繋いでいないとき DEBUG のイベントが無効になる。繋ぐと対象のターゲットだけ届く。切ると無効に戻る。遅いクライアントは取りこぼした件数を受け取り、ノードを止めない
- [ ] live：`logs.rs` に足す。二つの meshd を起動し、`meshd logs --filter 'messaging_runtime=debug' --for 3s --json` を実行する。その間にエンティティを一つ publish する。出力に publish の DEBUG イベントが入り、同じ時間の stderr には入らないことを確かめる。終了後に `--recent 50` が `link up` を返すことを確かめる
- [ ] perf：指標は、tap を繋いでいないときに DEBUG の呼び出し箇所が評価される回数。0 でなければ不合格。プロトタイプでは 0 でした（下の「確かめたこと」）。あわせて、tap を繋いでいない状態で meshd 二台の publish 往復時間を U5 の前後で測り、5% を超えて悪化したら不合格

## U6：ターゲット名の明示とイベント一覧

- [ ] 依存：U5
- [ ] 触るファイル：`messaging/messaging-runtime/src/runtime.rs`、`messaging/messaging-link-quinn/src/*.rs`、`coordination/coordination-node/src/traces.rs`、`docs/architecture.md`、各クレートの `tests/trace.rs`
- [ ] 変更：イベントとスパンのターゲットを、モジュールの位置ではなく定数（`messaging_runtime`、`messaging_link_quinn`、`coordination_node`）で指定する。`docs/architecture.md` に、イベント名、水準、欄、意味の表を足す。表はテストと照合する
- [ ] 見える結果：モジュールを動かしても `--filter` の指定が壊れない。フィルタに書ける名前が一か所で分かる
- [ ] unit：`tests/trace.rs` が、出たイベントのターゲットが三つの定数のどれかであることを確かめる。新しいテストが `docs/architecture.md` の表を読み、trace のテストが捕まえたイベント名の集合と一致することを確かめる。表にない名前が出たら落ちる
- [ ] live：`meshd logs --filter 'messaging_runtime=debug'` が U6 の前後で同じイベントを返す
- [ ] perf：該当なし。文字列の定数を変えるだけで、出すイベントの数は変わらない

## U7：エージェント向けの手順書

- [ ] 依存：U6
- [ ] 触るファイル：`.claude/skills/debug-mesh/SKILL.md`（新規）、`AGENTS.md` の Commands の一行
- [ ] 変更：症状から始めて、どのコマンドをどの順に実行し、何を比べるかを書く。例：「要求がタイムアウトする」なら、送信元の `routes` で次ホップを見る、経路上の各ノードの `status` でダイジェストを比べる、ずれたノードの `lsdb` を見る、`logs --filter ... --for 10s` で `(src, request)` を追う
- [ ] 見える結果：何も知らないエージェントが、手順書と CLI だけで原因に着く
- [ ] live：二つの障害を仕込んで、新しいエージェントに手順書だけを渡す。一つ目は、片方のノードの鍵が相手の名簿にない（`peers` と `logs` で分かるはず）。二つ目は、三ノードの直線で中央を止める（`routes` と `lsdb` で分かるはず）。エージェントが原因を正しく言えたら合格
- [ ] unit と perf：該当なし。文書だけの変更

`.claude/skills` は、このセッションのサンドボックスからは書けません。U7 のファイルは、許可をもらって書くか、あなたが置く必要があります。

## 確かめたこと

- プロトタイプで、接続ごとのフィルタが成り立つことを確かめました。場所は `$TMPDIR/trace-proto`（捨てるコード）、tracing-subscriber 0.3.23 です。tap を繋がないとき、DEBUG の欄の評価は 0 回でした。`messaging_runtime=debug` で繋ぐと DEBUG と INFO が tap に届き、stderr は INFO のままでした。外すと評価は増えませんでした。
- 同じプロトタイプで、繋いでいる間はフィルタ対象でないターゲットの DEBUG の欄も評価されました（2 箇所のうち 2 箇所）。届きはしませんが、評価の費用は払います。繋いでいる間の費用はフィルタより広い、と読んでください。
- `quinn::Connection` の `rtt()` と `stats()` が同期で呼べることは、既存のコードで確かめました。

## 確かめていないこと

- `Peering` と `Connections` から `PeerCandidate` の欄をすべて埋められるかは、公開されている関数の一覧から推測しただけです。`failures` を数えていなければ、U1 で足すか、欄を落とします。
- `Route` にホップ数は入れていません。`spf::first_hops` は最初のホップだけを返します。距離が安く取れるなら U1 で足します。
- U1 と U5 の perf の基準値は、まだ測っていません。各単位の最初の作業として測ります。
- 100 ノードのシミュレーション（`cargo xtask ci`）は、U1 が `Node` の読み取りしか足さないので不要と見ています。ダイジェストを更新時に計算する形に変えた場合は必要です。
- DDIL のシナリオ（`verify-mesh`）は meshd ではなく `ddil_process` を動かします。ソケットがないので、この計画の CLI では調べられません。そこも調べたいなら、`ddil_process` を meshd に寄せるか、同じ gRPC を載せる単位を足します。

## 決めてほしいこと

1. U5 の直近イベントのバッファ（1024 件、INFO 以上）を入れるか。入れないなら U5 は小さくなりますが、繋ぐ前に起きたことは stderr か journal を読むしかなくなります。入れるほうを勧めます。
2. U6 の一覧を `docs/architecture.md` に置いてよいか。AGENTS.md は「いま正しいこと」の置き場を architecture.md、rules.md、コードに限っています。一覧は「いま正しいこと」なので architecture.md に置く案にしました。
3. DDIL のシナリオも CLI で調べられるようにするか。
