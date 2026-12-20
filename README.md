# どわーwツイッチ

Twitch版「どわーw tube / どわーwニコ」。配信をニコニコ風の弾幕コメント付きで見る
オリジナルフロントエンドです。公式ロゴ・公式画像素材は使っていません。

- Python標準ライブラリのみ（`pip install` 不要）
- 単一 `index.html` + `server.py`
- スプラッシュ（INITIALIZING → READY、Renderコールドスタート時は再試行）
- 共通パスワードゲート（環境変数 `DOWA_PASSWORD`）
- タブレット横画面基準 + スマホ下部ナビ、ダーク/ライトテーマ

## できること

- **ホーム**: DOROKUSAメンバー7人のライブ判定（配信中が上）、お気に入りのライブ表示、
  日本語配信を視聴者数順に一覧（もっと見る対応）
- **カテゴリ**: 人気カテゴリ一覧 → カテゴリ内の日本語配信一覧
- **検索**: 配信者検索 + カテゴリ検索（検索履歴サジェスト付き）
- **配信視聴**: 公式埋め込みプレイヤー + チャット埋め込み。
  ライブチャットを IRC WebSocket（匿名接続）で受信して画面に流す**弾幕モード**
  （ON/OFF・速度・不透明度・サイズ・NGワード、チャット欄/両方/なし切替）
- **チャンネル**: プロフィール、配信中なら視聴へ、アーカイブ（VOD）一覧、
  クリップ一覧（24時間/1週間/1ヶ月/全期間、再生数順）
- **VOD視聴**: 公式埋め込み（Player JS API）+ **チャットリプレイ弾幕**
  （再生位置に同期）+ **コメント密度ヒートマップ**（クリックでシーク、
  盛り上がり時刻トップ5）
- **クリップ視聴**: 公式埋め込み + 同じ配信者の人気クリップ
- **マルチ視聴**: 2〜4配信を同時表示。音声は1配信だけON（切替時は読み直し）
- **お気に入り配信者 / 履歴 / 設定**（localStorage保存）

## データ取得の仕組み（優先順位）

1. **公式 Helix API** — 環境変数 `TWITCH_CLIENT_ID` / `TWITCH_CLIENT_SECRET`
   がある場合。app access token を取得して
   `/streams?language=ja`・`/search/channels`・`/search/categories`・
   `/videos`・`/clips`・`/users` などを使う。
2. **公開GraphQLフォールバック** — キーが無い／Helixが失敗した場合。
   Twitch Web版が使っている `gql.twitch.tv`（Web用Client-ID）へ問い合わせる。
   キー無しでも配信一覧・検索・カテゴリ・VOD・クリップ・チャットリプレイは動く。
   ただし非公式経路なので、Twitch側の仕様変更で止まる可能性がある。
   その場合も埋め込み再生と弾幕受信は動く。
3. **decapi.me** — GraphQLも失敗した場合の最終手段。登録配信者のライブ判定だけ返す。

画面には「データ取得: ○○」と、どの経路で取れたかを正直に表示します。
外部取得はサーバー経由で、許可ホスト（gql.twitch.tv / api.twitch.tv /
id.twitch.tv / decapi.me）以外へは接続しません。短いTTLのサーバーキャッシュ付き。

### キー無しでできないこと / 注意

- チャットリプレイは Helix に無いため、キー有無にかかわらず GraphQL 経由。
  cursorページングは integrity check で弾かれるため offset 方式で取得する
  （再生位置に合わせて取り直す）。
- チャット保存がオフのVOD・削除済みVODはリプレイ取得不可。その旨を表示する。
- 公式埋め込み再生のため、広告は消せない。チャット投稿には Twitch ログインが必要
  （チャット欄モードで投稿できる）。
- フォロワー数は GraphQL 経路でのみ取得（Helix の app token では取れない）。

## Helixキーの登録（任意・無料）

キー無しでも動きますが、公式APIの方が安定します。登録は数分で終わります。

1. Twitchアカウントで https://dev.twitch.tv/console/apps を開く
   （初回は開発者登録と、2要素認証の設定が必要な場合があります）
2. 「アプリケーションを登録する」を押す
   - 名前: 好きな名前（例: `dowa-w-twitch`。他と被ると弾かれるので少し変える）
   - OAuthリダイレクトURL: `http://localhost`（このサイトでは使わないが必須項目）
   - カテゴリ: `Website Integration` あたり
3. 作成後、アプリ詳細画面で **クライアントID** をコピー
4. 「新しいシークレット」を押して **クライアントシークレット** を発行してコピー
   （シークレットは他人に見せない。GitHubにも上げない）
5. Render のサービス画面 → Environment で2つを登録して再デプロイ
   - `TWITCH_CLIENT_ID` = クライアントID
   - `TWITCH_CLIENT_SECRET` = クライアントシークレット

登録後はサイトの「設定」画面と各一覧の「データ取得: 公式Helix API」表示で確認できます。

## ローカル起動

```bash
cd ~/workspace/dowa-w-twitch
DOWA_PASSWORD=好きなパスワード python3 server.py
# http://localhost:8000 を開く
```

環境変数:

| 変数 | 必須 | 説明 |
|---|---|---|
| `DOWA_PASSWORD` | 推奨 | 共通パスワード。未設定時の初期値は `dowa2026`（公開前に必ず変える） |
| `TWITCH_CLIENT_ID` | 任意 | Helix API用クライアントID |
| `TWITCH_CLIENT_SECRET` | 任意 | Helix API用クライアントシークレット |
| `PORT` | 任意 | 待ち受けポート（既定 8000。Renderでは自動） |
| `DOWA_SECRET` | 任意 | ログインCookie署名鍵（未設定時はパスワードから生成） |

## Renderへデプロイ

`render.yaml` があるので、GitHubリポジトリを作って Render の
「New + → Blueprint」で選ぶだけ。`DOWA_PASSWORD`（と任意でTwitchキー2つ）を
入力すれば公開できます。無料プランは無アクセスでスリープし、次回アクセス時に
スプラッシュ画面で起きるまで待つ形になります。

## DOROKUSAメンバーのログイン名

2026-12-20に検索・照会で確認済み:
加藤純一 `kato_junichi0817` / ゆゆうた `yuyuta0702` /
布団ちゃん `indegnasen0706` / もこう `mokouliszt1` / おにや `oniyadayo` /
あっさりしょこ `assarisyoko1` / バトラ `batora324`
