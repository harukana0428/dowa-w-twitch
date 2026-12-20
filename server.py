#!/usr/bin/env python3
"""
どわーwツイッチ — Twitch版「どわーw tube / どわーwニコ」（バックエンド）

前作の土台（スプラッシュ＋共通パスワード＋単一HTML）を流用した
オリジナル実装。Python標準ライブラリのみで動作します（pip install 不要）。

データ取得の優先順位:
  1) 環境変数 TWITCH_CLIENT_ID / TWITCH_CLIENT_SECRET があれば
     公式 Helix API（app access token）を使う。
  2) キーが無い／Helixが失敗した場合は、Twitch Web版が使っている
     公開GraphQL（gql.twitch.tv、Web用Client-ID）へフォールバックする。
     ※ 非公式経路のため、Twitch側の仕様変更で止まる可能性があります。
       その場合でもサイト自体（埋め込み再生・弾幕）は動きます。
  3) GraphQLも失敗した場合は decapi.me の公開エンドポイントで
     登録配信者のライブ判定だけでも返す（ホームが空にならないため）。

再生は公式埋め込みプレイヤー（フロント側 iframe）。
ライブ弾幕はフロントが Twitch IRC WebSocket へ匿名接続して受信する。
スマホ等で Twitch 系ホストがブロックされる環境向けに、設定で接続経路を
切り替えられる（データ取得経路の固定 / チャットを自サーバー経由SSE中継 /
サムネイル・アイコンを自サーバー経由プロキシ）。
VODチャットリプレイは GraphQL の video.comments（offset指定）で取得する。
  ※ cursorページングは integrity check で弾かれるため offset 方式のみ。

起動:  python3 server.py            （PORT環境変数、既定 8000）
パスワード: 環境変数 DOWA_PASSWORD（未設定時の初期値は README 参照）
"""
import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import socket
import ssl
import threading
import time
from collections import deque
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
PASSWORD = os.environ.get("DOWA_PASSWORD", "dowa2026")
SECRET = os.environ.get("DOWA_SECRET", "").encode() or hashlib.sha256(
    ("dowa-w-twitch:" + PASSWORD).encode()
).digest()
PORT = int(os.environ.get("PORT", "8000"))

TWITCH_CLIENT_ID = os.environ.get("TWITCH_CLIENT_ID", "").strip()
TWITCH_CLIENT_SECRET = os.environ.get("TWITCH_CLIENT_SECRET", "").strip()
HELIX_ENABLED = bool(TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET)

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
# Twitch Web版フロントエンドが公開で使っている Client-ID（秘密情報ではない）
GQL_CLIENT_ID = "kimne78kx3ncx6brgo4mv6wki5h1ko"

LOGIN_RE = re.compile(r"^[a-z0-9_]{1,30}$")
ID_RE = re.compile(r"^\d{1,20}$")
SLUG_RE = re.compile(r"^[A-Za-z0-9_-]{1,120}$")

# DOROKUSAメンバー（ログイン名は2026-12-20に検索・照会で確認済み）
DOROKUSA = [
    {"login": "kato_junichi0817", "label": "加藤純一"},
    {"login": "yuyuta0702", "label": "ゆゆうた"},
    {"login": "indegnasen0706", "label": "布団ちゃん"},
    {"login": "mokouliszt1", "label": "もこう"},
    {"login": "oniyadayo", "label": "おにや"},
    {"login": "assarisyoko1", "label": "あっさりしょこ"},
    {"login": "batora324", "label": "バトラ"},
]

_cache = {}
_helix_token = {"value": "", "expires": 0.0}


def cache_get(key):
    hit = _cache.get(key)
    if hit and hit[0] > time.time():
        return hit[1]
    return None


def cache_set(key, data, ttl=60):
    _cache[key] = (time.time() + ttl, data)
    if len(_cache) > 400:
        for k in list(_cache)[:120]:
            _cache.pop(k, None)


class UpstreamError(Exception):
    pass


def fetch(url, headers=None, data=None, timeout=15):
    # 外部取得は許可ホストのみ（SSRF対策）
    host = urllib.parse.urlparse(url).hostname or ""
    if host not in ("gql.twitch.tv", "api.twitch.tv", "id.twitch.tv",
                    "decapi.me"):
        raise ValueError(f"許可されていないホストです: {host}")
    h = {"User-Agent": UA, "Accept": "application/json",
         "Accept-Language": "ja"}
    h.update(headers or {})
    req = urllib.request.Request(url, headers=h, data=data)
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return res.status, res.headers, res.read()


def fetch_json(url, headers=None, data=None, timeout=15):
    _s, _h, body = fetch(url, headers, data, timeout)
    return json.loads(body.decode("utf-8", "replace"))


# ---------- 正規化 ----------

def norm_stream(login, display_name, avatar, title, viewers, game_name,
                game_id, thumbnail, started_at, tags=None):
    return {
        "login": login or "", "displayName": display_name or login or "",
        "avatar": avatar or "", "title": title or "",
        "viewers": viewers, "game": game_name or "", "gameId": game_id or "",
        "thumbnail": thumbnail or "", "startedAt": started_at or "",
        "tags": tags or [],
    }


def gql_stream_node(node):
    b = node.get("broadcaster") or {}
    g = node.get("game") or {}
    return norm_stream(
        b.get("login"), b.get("displayName"), b.get("profileImageURL"),
        node.get("title"), node.get("viewersCount"),
        g.get("displayName") or g.get("name"), g.get("id"),
        node.get("previewImageURL"), node.get("createdAt"),
        [t.get("name") for t in (node.get("freeformTags") or []) if t.get("name")],
    )


def gql_user_stream(user):
    s = user.get("stream")
    if not s:
        return None
    g = s.get("game") or {}
    return norm_stream(
        user.get("login"), user.get("displayName"),
        user.get("profileImageURL"), s.get("title"), s.get("viewersCount"),
        g.get("displayName") or g.get("name"), g.get("id"),
        s.get("previewImageURL"), s.get("createdAt"),
        [t.get("name") for t in (s.get("freeformTags") or []) if t.get("name")],
    )


def norm_channel(user):
    return {
        "login": user.get("login", ""),
        "displayName": user.get("displayName") or user.get("login", ""),
        "avatar": user.get("profileImageURL") or "",
        "banner": user.get("bannerImageURL") or "",
        "description": user.get("description") or "",
        "followers": (user.get("followers") or {}).get("totalCount"),
        "stream": gql_user_stream(user),
    }


def norm_vod(node, owner_login="", owner_name=""):
    g = node.get("game") or {}
    return {
        "id": node.get("id", ""), "title": node.get("title", ""),
        "thumbnail": node.get("previewThumbnailURL") or "",
        "duration": node.get("lengthSeconds"),
        "views": node.get("viewCount"),
        "publishedAt": node.get("publishedAt") or "",
        "game": g.get("displayName") or g.get("name") or "",
        "ownerLogin": owner_login, "ownerName": owner_name,
    }


def norm_clip(node, owner_login="", owner_name=""):
    g = node.get("game") or {}
    b = node.get("broadcaster") or {}
    return {
        "slug": node.get("slug", ""), "title": node.get("title", ""),
        "thumbnail": node.get("thumbnailURL") or "",
        "views": node.get("viewCount"),
        "duration": node.get("durationSeconds"),
        "createdAt": node.get("createdAt") or "",
        "curator": (node.get("curator") or {}).get("displayName") or "",
        "game": g.get("displayName") or g.get("name") or "",
        "ownerLogin": b.get("login") or owner_login,
        "ownerName": b.get("displayName") or owner_name,
        "ownerAvatar": b.get("profileImageURL") or "",
    }


def norm_category(node):
    return {
        "id": node.get("id", ""), "name": node.get("name", ""),
        "displayName": node.get("displayName") or node.get("name", ""),
        "boxArt": node.get("boxArtURL") or "",
        "viewers": node.get("viewersCount"),
    }


# ---------- GraphQL（キー無しフォールバック） ----------

def gql(query, variables=None, timeout=15):
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    data = fetch_json(
        "https://gql.twitch.tv/gql",
        {"Client-Id": GQL_CLIENT_ID, "Content-Type": "application/json"},
        json.dumps(payload).encode(), timeout=timeout)
    if data.get("errors") and not data.get("data"):
        raise UpstreamError("GraphQLエラー: " +
                            str(data["errors"][0].get("message", ""))[:120])
    return data.get("data") or {}


STREAM_FIELDS = ("id title viewersCount createdAt language "
                 "previewImageURL(width:440,height:248) "
                 "broadcaster{login displayName profileImageURL(width:70)} "
                 "game{id name displayName} freeformTags{name}")
USER_FIELDS = ("id login displayName description profileImageURL(width:150) "
               "bannerImageURL followers{totalCount} "
               "stream{id title viewersCount createdAt "
               "previewImageURL(width:440,height:248) "
               "game{id name displayName} freeformTags{name}}")


def gql_streams(lang="JA", category_id="", cursor="", limit=30):
    # 実測: トップの streams は first>30 だと0件になる（カテゴリ内は60可）
    if category_id:
        limit = 60
        q = ("query($id:ID!,$cur:Cursor){game(id:$id){id name displayName "
             "boxArtURL(width:144,height:192) viewersCount "
             "streams(first:%d,after:$cur,options:{languages:[\"ja\"],"
             "sort:VIEWER_COUNT}){edges{cursor node{%s}} "
             "pageInfo{hasNextPage}}}}" % (limit, STREAM_FIELDS))
        data = gql(q, {"id": category_id, "cur": cursor or None})
        game = data.get("game") or {}
        conn = game.get("streams") or {}
        category = norm_category(game) if game else None
    else:
        q = ("query($cur:Cursor){streams(first:%d,after:$cur,"
             "options:{languages:[%s],sort:VIEWER_COUNT})"
             "{edges{cursor node{%s}} pageInfo{hasNextPage}}}"
             % (limit, lang, STREAM_FIELDS))
        data = gql(q, {"cur": cursor or None})
        conn = data.get("streams") or {}
        category = None
    edges = conn.get("edges") or []
    return {
        "items": [gql_stream_node(e["node"]) for e in edges if e.get("node")],
        "cursor": edges[-1]["cursor"] if edges else "",
        "hasNext": bool((conn.get("pageInfo") or {}).get("hasNextPage")),
        "category": category,
    }


def gql_users(logins):
    """複数ユーザーのライブ判定をエイリアスで1リクエストにまとめる。"""
    parts = []
    for i, login in enumerate(logins):
        parts.append('u%d:user(login:"%s"){%s}' % (i, login, USER_FIELDS))
    data = gql("query{" + " ".join(parts) + "}")
    out = []
    for i, login in enumerate(logins):
        user = data.get(f"u{i}")
        if user:
            out.append(norm_channel(user))
        else:
            out.append({"login": login, "displayName": login, "avatar": "",
                        "banner": "", "description": "", "followers": None,
                        "stream": None, "notFound": True})
    return out


def gql_search(q):
    query = ("query($q:String!){"
             "searchUsers(userQuery:$q,first:20){edges{node{%s}}} "
             "searchCategories(query:$q,first:12){edges{node{id name "
             "displayName boxArtURL(width:144,height:192) viewersCount}}}}"
             % USER_FIELDS)
    data = gql(query, {"q": q})
    channels = [norm_channel(e["node"])
                for e in ((data.get("searchUsers") or {}).get("edges") or [])
                if e.get("node")]
    # フォロワー数順に寄せる（同名の本物を上へ）
    channels.sort(key=lambda c: -(c["followers"] or 0))
    categories = [norm_category(e["node"])
                  for e in ((data.get("searchCategories") or {})
                            .get("edges") or []) if e.get("node")]
    return {"channels": channels, "categories": categories}


def gql_categories(cursor="", limit=60):
    q = ("query($cur:Cursor){games(first:%d,after:$cur){edges{cursor node{"
         "id name displayName boxArtURL(width:144,height:192) viewersCount}} "
         "pageInfo{hasNextPage}}}" % limit)
    data = gql(q, {"cur": cursor or None})
    conn = data.get("games") or {}
    edges = conn.get("edges") or []
    return {
        "items": [norm_category(e["node"]) for e in edges if e.get("node")],
        "cursor": edges[-1]["cursor"] if edges else "",
        "hasNext": bool((conn.get("pageInfo") or {}).get("hasNextPage")),
    }


def gql_channel_videos(login, cursor="", limit=30):
    q = ("query($login:String!,$cur:Cursor){user(login:$login){login "
         "displayName videos(first:%d,types:ARCHIVE,sort:TIME,after:$cur)"
         "{edges{cursor node{id title lengthSeconds viewCount publishedAt "
         "previewThumbnailURL(width:440,height:248) game{displayName}}} "
         "pageInfo{hasNextPage}}}}" % limit)
    data = gql(q, {"login": login, "cur": cursor or None})
    user = data.get("user") or {}
    conn = user.get("videos") or {}
    edges = conn.get("edges") or []
    return {
        "items": [norm_vod(e["node"], user.get("login", ""),
                           user.get("displayName", ""))
                  for e in edges if e.get("node")],
        "cursor": edges[-1]["cursor"] if edges else "",
        "hasNext": bool((conn.get("pageInfo") or {}).get("hasNextPage")),
    }


CLIP_PERIODS = {"day": "LAST_DAY", "week": "LAST_WEEK",
                "month": "LAST_MONTH", "all": "ALL_TIME"}


def gql_channel_clips(login, period="week", cursor="", limit=30):
    crit = CLIP_PERIODS.get(period, "LAST_WEEK")
    q = ("query($login:String!,$cur:Cursor){user(login:$login){login "
         "displayName clips(first:%d,criteria:{period:%s},after:$cur)"
         "{edges{cursor node{id slug title viewCount durationSeconds "
         "createdAt thumbnailURL(width:440,height:248) "
         "curator{displayName} game{displayName}}} "
         "pageInfo{hasNextPage}}}}" % (limit, crit))
    data = gql(q, {"login": login, "cur": cursor or None})
    user = data.get("user") or {}
    conn = user.get("clips") or {}
    edges = conn.get("edges") or []
    return {
        "items": [norm_clip(e["node"], user.get("login", ""),
                            user.get("displayName", ""))
                  for e in edges if e.get("node")],
        "cursor": edges[-1]["cursor"] if edges else "",
        "hasNext": bool((conn.get("pageInfo") or {}).get("hasNextPage")),
    }


def gql_video(video_id):
    q = ("query($id:ID!){video(id:$id){id title lengthSeconds viewCount "
         "publishedAt previewThumbnailURL(width:440,height:248) "
         "game{displayName} owner{login displayName "
         "profileImageURL(width:70)}}}")
    data = gql(q, {"id": video_id})
    v = data.get("video")
    if not v:
        raise UpstreamError("VODが見つかりませんでした（削除・非公開の可能性）")
    owner = v.get("owner") or {}
    out = norm_vod(v, owner.get("login", ""), owner.get("displayName", ""))
    out["ownerAvatar"] = owner.get("profileImageURL") or ""
    return out


def gql_clip(slug):
    q = ("query($slug:ID!){clip(slug:$slug){id slug title viewCount "
         "durationSeconds createdAt thumbnailURL(width:440,height:248) "
         "curator{displayName} game{displayName} "
         "broadcaster{login displayName profileImageURL(width:70)}}}")
    data = gql(q, {"slug": slug})
    c = data.get("clip")
    if not c:
        raise UpstreamError("クリップが見つかりませんでした")
    return norm_clip(c)


# ---------- わかめtube式 HLS 再生 ----------
# 公式埋め込み(player.twitch.tv)を使わず、サーバー側で再生トークンを取り、
# usher のマスタープレイリストを自サーバー経由で中継して hls.js で再生する。
# マニフェストだけ中継し、映像セグメントは Twitch CDN から直接読む。
# player.twitch.tv がブロックされる回線でも、自サーバーが開ければ再生できる。

def playback_token(login="", vod_id=""):
    q = ("query PlaybackAccessToken_Template($login:String!,$isLive:Boolean!,"
         "$vodID:ID!,$isVod:Boolean!,$playerType:String!){"
         "streamPlaybackAccessToken(channelName:$login,params:{platform:\"web\","
         "playerBackend:\"mediaplayer\",playerType:$playerType})"
         "@include(if:$isLive){value signature authorization{isForbidden}}"
         "videoPlaybackAccessToken(id:$vodID,params:{platform:\"web\","
         "playerBackend:\"mediaplayer\",playerType:$playerType})"
         "@include(if:$isVod){value signature authorization{isForbidden}}}")
    data = gql(q, {"login": login, "isLive": bool(login),
                   "vodID": vod_id, "isVod": bool(vod_id),
                   "playerType": "embed"})
    t = (data.get("streamPlaybackAccessToken")
         or data.get("videoPlaybackAccessToken") or {})
    if not t.get("value") or not t.get("signature") or \
            (t.get("authorization") or {}).get("isForbidden"):
        raise UpstreamError("再生トークンを取得できませんでした"
                            "（オフライン・限定配信の可能性）")
    return t


def usher_url(login="", vod_id=""):
    t = playback_token(login, vod_id)
    live = bool(login)
    path = (f"api/v2/channel/hls/{login}" if live else f"vod/v2/{vod_id}")
    params = {
        "platform": "web", "p": str(secrets.randbelow(999999)),
        "allow_source": "true", "allow_audio_only": "true",
        "playlist_include_framerate": "true", "multigroup_video": "false",
        "supported_codecs": "h264",
    }
    if live:
        params.update({"sig": t["signature"], "token": t["value"],
                       "fast_bread": "true"})
    else:
        params.update({"nauthsig": t["signature"], "nauth": t["value"]})
    return (f"https://usher.ttvnw.net/{path}.m3u8?"
            + urllib.parse.urlencode(params))


def hls_host_ok(host):
    return host == "usher.ttvnw.net" or host.endswith(".ttvnw.net")


def fetch_manifest(url):
    """マニフェスト(m3u8)だけ取得して、URLを書き換えて返す。

    variantプレイリストへの参照は自サーバーの /api/hls-proxy 経由にし、
    セグメント等の参照は絶対URL化して CDN から直接読ませる。
    """
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or not hls_host_ok(parsed.hostname or ""):
        raise ValueError("許可されていない再生URLです")
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=15) as res:
        text = res.read(2_000_000).decode("utf-8", "replace")
        final_url = res.geturl()
    if "#EXTM3U" not in text[:200]:
        raise UpstreamError("再生リストを取得できませんでした")
    out = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            # URI="..." 属性（EXT-X-MEDIA / EXT-X-MAP / EXT-X-KEY 等）
            def fix_uri(m):
                abs_url = urllib.parse.urljoin(final_url, m.group(1))
                if ".m3u8" in abs_url:
                    return ('URI="/api/hls-proxy?u='
                            + urllib.parse.quote(abs_url, safe="") + '"')
                return f'URI="{abs_url}"'
            out.append(re.sub(r'URI="([^"]+)"', fix_uri, stripped))
        else:
            abs_url = urllib.parse.urljoin(final_url, stripped)
            if ".m3u8" in abs_url:
                out.append("/api/hls-proxy?u="
                           + urllib.parse.quote(abs_url, safe=""))
            else:
                out.append(abs_url)
    return "\n".join(out) + "\n"


def gql_video_comments(video_id, offset):
    """offset秒付近のチャットリプレイを最大100件返す。

    cursorページングは integrity check で弾かれるため、
    クライアントは再生位置に合わせて offset をずらして呼び直す。
    """
    q = ("query($id:ID!,$off:Int){video(id:$id){comments(first:100,"
         "contentOffsetSeconds:$off){edges{node{id contentOffsetSeconds "
         "commenter{displayName} message{fragments{text} userColor}}} "
         "pageInfo{hasNextPage}}}}")
    data = gql(q, {"id": video_id, "off": int(offset)}, timeout=20)
    video = data.get("video")
    if video is None:
        raise UpstreamError("VODが見つかりませんでした")
    conn = video.get("comments")
    if conn is None:
        raise UpstreamError("チャットリプレイを取得できませんでした"
                            "（チャット保存オフ・削除済みの可能性）")
    comments = []
    for e in conn.get("edges") or []:
        node = e.get("node") or {}
        msg = node.get("message") or {}
        text = "".join(f.get("text", "") for f in (msg.get("fragments") or []))
        if not text:
            continue
        comments.append({
            "id": node.get("id", ""),
            "offset": node.get("contentOffsetSeconds") or 0,
            "name": (node.get("commenter") or {}).get("displayName") or "",
            "text": text,
            "color": msg.get("userColor") or "",
        })
    comments.sort(key=lambda c: c["offset"])
    return {
        "comments": comments,
        "hasNext": bool((conn.get("pageInfo") or {}).get("hasNextPage")),
        "from": comments[0]["offset"] if comments else int(offset),
        "to": comments[-1]["offset"] if comments else int(offset),
    }


def api_video_heatmap(video_id, duration, route="auto"):
    route = norm_route(route)
    if route in ("helix", "decapi"):
        raise UpstreamError(
            "コメント密度ヒートマップは公開GraphQLでしか取得できません。"
            "設定でデータ取得を「自動」か「公開GraphQL固定」に"
            "切り替えると表示されます")
    """コメント密度ヒートマップ。区間ごとに offset サンプリングする。"""
    duration = int(duration or 0)
    if duration <= 0:
        duration = gql_video(video_id)["duration"] or 0
    if duration <= 0:
        raise UpstreamError("VODの長さが分かりませんでした")
    key = f"heatmap:{video_id}"
    cached = cache_get(key)
    if cached:
        return cached
    buckets_n = 48
    bucket_len = max(30, duration // buckets_n)

    def sample(i):
        start = i * bucket_len
        try:
            res = gql_video_comments(video_id, start)
        except Exception:
            return i, 0
        inside = [c for c in res["comments"]
                  if start <= c["offset"] < start + bucket_len]
        if res["hasNext"] and res["to"] < start + bucket_len and inside:
            # 100件上限で区間を覆い切れていない場合は密度から推定
            covered = max(1, res["to"] - start)
            est = int(len(inside) / covered * bucket_len)
            return i, max(len(inside), est)
        return i, len(inside)

    buckets = [0] * buckets_n
    with ThreadPoolExecutor(max_workers=8) as pool:
        for i, count in pool.map(sample, range(buckets_n)):
            buckets[i] = count
    top = sorted(range(buckets_n), key=lambda i: -buckets[i])[:5]
    result = {
        "duration": duration, "bucketLen": bucket_len, "buckets": buckets,
        "max": max(buckets) if buckets else 0,
        "top": [{"at": i * bucket_len, "count": buckets[i]}
                for i in sorted(top) if buckets[i] > 0],
        "source": "GraphQL video.comments サンプリング推定",
    }
    cache_set(key, result, 3600)
    return result


# ---------- decapi.me（最終フォールバック: ライブ判定のみ） ----------

def decapi_user(login):
    def get(path):
        _s, _h, body = fetch(f"https://decapi.me/twitch/{path}/{login}",
                             {"Accept": "text/plain"}, timeout=10)
        return body.decode("utf-8", "replace").strip()

    uptime = get("uptime")
    live = "offline" not in uptime.lower() and "error" not in uptime.lower()
    stream = None
    if live:
        try:
            viewers = int(get("viewercount"))
        except Exception:
            viewers = None
        stream = norm_stream(login, login, "", get("status"), viewers,
                             get("game"), "", "", "")
    return {"login": login, "displayName": login, "avatar": "",
            "banner": "", "description": "", "followers": None,
            "stream": stream}


# ---------- Helix（公式API・キーがある場合） ----------

def helix_token():
    if _helix_token["value"] and _helix_token["expires"] > time.time() + 60:
        return _helix_token["value"]
    body = urllib.parse.urlencode({
        "client_id": TWITCH_CLIENT_ID,
        "client_secret": TWITCH_CLIENT_SECRET,
        "grant_type": "client_credentials",
    }).encode()
    data = fetch_json("https://id.twitch.tv/oauth2/token",
                      {"Content-Type": "application/x-www-form-urlencoded"},
                      body, timeout=15)
    _helix_token["value"] = data["access_token"]
    _helix_token["expires"] = time.time() + int(data.get("expires_in", 3600))
    return _helix_token["value"]


def helix(path, params=None):
    qs = urllib.parse.urlencode(params or {}, doseq=True)
    url = f"https://api.twitch.tv/helix/{path}" + (f"?{qs}" if qs else "")
    return fetch_json(url, {
        "Client-Id": TWITCH_CLIENT_ID,
        "Authorization": f"Bearer {helix_token()}",
    }, timeout=15)


def helix_thumb(url, w=440, h=248):
    return (url or "").replace("{width}", str(w)).replace("{height}", str(h))


def helix_stream_item(it, users=None):
    u = (users or {}).get(it.get("user_login")) or {}
    return norm_stream(
        it.get("user_login"), it.get("user_name"),
        u.get("profile_image_url", ""), it.get("title"),
        it.get("viewer_count"), it.get("game_name"), it.get("game_id"),
        helix_thumb(it.get("thumbnail_url")), it.get("started_at"),
        it.get("tags") or [])


def helix_users_map(logins):
    if not logins:
        return {}
    data = helix("users", {"login": logins[:100]})
    return {u["login"]: u for u in data.get("data") or []}


def helix_streams(category_id="", cursor="", limit=60):
    params = {"first": limit, "language": "ja"}
    if category_id:
        params["game_id"] = category_id
    if cursor:
        params["after"] = cursor
    data = helix("streams", params)
    items_raw = data.get("data") or []
    users = helix_users_map([it["user_login"] for it in items_raw])
    category = None
    if category_id:
        g = helix("games", {"id": category_id}).get("data") or []
        if g:
            category = {"id": g[0]["id"], "name": g[0]["name"],
                        "displayName": g[0]["name"],
                        "boxArt": helix_thumb(g[0].get("box_art_url"), 144, 192),
                        "viewers": None}
    return {
        "items": [helix_stream_item(it, users) for it in items_raw],
        "cursor": (data.get("pagination") or {}).get("cursor", ""),
        "hasNext": bool((data.get("pagination") or {}).get("cursor")),
        "category": category,
    }


def helix_users(logins):
    users = helix_users_map(logins)
    streams = {}
    if logins:
        data = helix("streams", {"user_login": logins[:100], "first": 100})
        for it in data.get("data") or []:
            streams[it["user_login"]] = it
    out = []
    for login in logins:
        u = users.get(login)
        if not u:
            out.append({"login": login, "displayName": login, "avatar": "",
                        "banner": "", "description": "", "followers": None,
                        "stream": None, "notFound": True})
            continue
        stream = None
        if login in streams:
            stream = helix_stream_item(streams[login], users)
        out.append({
            "login": login, "displayName": u.get("display_name") or login,
            "avatar": u.get("profile_image_url") or "",
            "banner": u.get("offline_image_url") or "",
            "description": u.get("description") or "",
            "followers": None,  # Helixはapp tokenだけでは取得不可
            "stream": stream,
        })
    return out


def helix_search(q):
    ch = helix("search/channels", {"query": q, "first": 20})
    channels = []
    for it in ch.get("data") or []:
        stream = None
        if it.get("is_live"):
            stream = norm_stream(it["broadcaster_login"],
                                 it.get("display_name"),
                                 it.get("thumbnail_url"), it.get("title"),
                                 None, it.get("game_name"),
                                 it.get("game_id"), "", it.get("started_at"))
        channels.append({
            "login": it["broadcaster_login"],
            "displayName": it.get("display_name") or it["broadcaster_login"],
            "avatar": it.get("thumbnail_url") or "", "banner": "",
            "description": "", "followers": None, "stream": stream,
        })
    cat = helix("search/categories", {"query": q, "first": 12})
    categories = [{"id": it["id"], "name": it["name"],
                   "displayName": it["name"],
                   "boxArt": helix_thumb(it.get("box_art_url"), 144, 192),
                   "viewers": None}
                  for it in cat.get("data") or []]
    return {"channels": channels, "categories": categories}


def helix_categories(cursor="", limit=60):
    params = {"first": limit}
    if cursor:
        params["after"] = cursor
    data = helix("games/top", params)
    return {
        "items": [{"id": it["id"], "name": it["name"],
                   "displayName": it["name"],
                   "boxArt": helix_thumb(it.get("box_art_url"), 144, 192),
                   "viewers": None} for it in data.get("data") or []],
        "cursor": (data.get("pagination") or {}).get("cursor", ""),
        "hasNext": bool((data.get("pagination") or {}).get("cursor")),
    }


def _parse_hms(text):
    total = 0
    for num, unit in re.findall(r"(\d+)([hms])", text or ""):
        total += int(num) * {"h": 3600, "m": 60, "s": 1}[unit]
    return total or None


def helix_channel_videos(login, cursor="", limit=30):
    users = helix_users_map([login])
    uid = (users.get(login) or {}).get("id")
    if not uid:
        raise UpstreamError("チャンネルが見つかりませんでした")
    params = {"user_id": uid, "type": "archive", "first": limit,
              "sort": "time"}
    if cursor:
        params["after"] = cursor
    data = helix("videos", params)
    items = []
    for it in data.get("data") or []:
        items.append({
            "id": it["id"], "title": it.get("title", ""),
            "thumbnail": helix_thumb(it.get("thumbnail_url")),
            "duration": _parse_hms(it.get("duration")),
            "views": it.get("view_count"),
            "publishedAt": it.get("published_at") or "",
            "game": "", "ownerLogin": login,
            "ownerName": it.get("user_name") or login,
        })
    return {"items": items,
            "cursor": (data.get("pagination") or {}).get("cursor", ""),
            "hasNext": bool((data.get("pagination") or {}).get("cursor"))}


def helix_channel_clips(login, period="week", cursor="", limit=30):
    users = helix_users_map([login])
    uid = (users.get(login) or {}).get("id")
    if not uid:
        raise UpstreamError("チャンネルが見つかりませんでした")
    params = {"broadcaster_id": uid, "first": limit}
    days = {"day": 1, "week": 7, "month": 30}.get(period)
    if days:
        start = time.strftime("%Y-%m-%dT%H:%M:%SZ",
                              time.gmtime(time.time() - days * 86400))
        params["started_at"] = start
    if cursor:
        params["after"] = cursor
    data = helix("clips", params)
    items = [{
        "slug": it["id"], "title": it.get("title", ""),
        "thumbnail": it.get("thumbnail_url") or "",
        "views": it.get("view_count"), "duration": it.get("duration"),
        "createdAt": it.get("created_at") or "",
        "curator": it.get("creator_name") or "", "game": "",
        "ownerLogin": login, "ownerName": it.get("broadcaster_name") or login,
        "ownerAvatar": "",
    } for it in data.get("data") or []]
    items.sort(key=lambda c: -(c["views"] or 0))
    return {"items": items,
            "cursor": (data.get("pagination") or {}).get("cursor", ""),
            "hasNext": bool((data.get("pagination") or {}).get("cursor"))}


def helix_video(video_id):
    data = helix("videos", {"id": video_id})
    rows = data.get("data") or []
    if not rows:
        raise UpstreamError("VODが見つかりませんでした（削除・非公開の可能性）")
    it = rows[0]
    users = helix_users_map([it["user_login"]])
    return {
        "id": it["id"], "title": it.get("title", ""),
        "thumbnail": helix_thumb(it.get("thumbnail_url")),
        "duration": _parse_hms(it.get("duration")),
        "views": it.get("view_count"),
        "publishedAt": it.get("published_at") or "", "game": "",
        "ownerLogin": it.get("user_login", ""),
        "ownerName": it.get("user_name", ""),
        "ownerAvatar": (users.get(it["user_login"]) or {})
                       .get("profile_image_url", ""),
    }


def helix_clip(slug):
    data = helix("clips", {"id": slug})
    rows = data.get("data") or []
    if not rows:
        raise UpstreamError("クリップが見つかりませんでした")
    it = rows[0]
    users = helix_users_map([it["broadcaster_name"].lower()])
    return {
        "slug": it["id"], "title": it.get("title", ""),
        "thumbnail": it.get("thumbnail_url") or "",
        "views": it.get("view_count"), "duration": it.get("duration"),
        "createdAt": it.get("created_at") or "",
        "curator": it.get("creator_name") or "", "game": "",
        "ownerLogin": it.get("broadcaster_name", "").lower(),
        "ownerName": it.get("broadcaster_name", ""),
        "ownerAvatar": (users.get(it["broadcaster_name"].lower()) or {})
                       .get("profile_image_url", ""),
    }


# ---------- 優先順位つきAPI ----------

ROUTES = ("auto", "gql", "decapi", "helix")


def norm_route(route):
    route = (route or "auto").strip().lower()
    return route if route in ROUTES else "auto"


def with_fallback(helix_fn, gql_fn, label, route="auto"):
    """経路設定に従って取得し、どちらで取れたか source に明記する。

    auto: Helix優先→GraphQL / gql: GraphQL固定 / helix: Helix固定
    （キー未設定ならその旨エラー）/ decapi: ここでは扱わず呼び出し側で処理。
    """
    route = norm_route(route)
    if route == "helix":
        if not HELIX_ENABLED:
            raise UpstreamError(
                "公式Helix固定に設定されていますが、サーバーに "
                "TWITCH_CLIENT_ID / TWITCH_CLIENT_SECRET が未設定です。"
                "設定で「自動」か「公開GraphQL固定」に戻すか、"
                "READMEの手順でキーを登録してください")
        try:
            result = helix_fn()
        except UpstreamError:
            raise
        except Exception as e:
            raise UpstreamError(f"{label}の取得に失敗しました"
                                f"（Helix固定・{type(e).__name__}）")
        result["source"] = "公式Helix API（固定）"
        return result
    if route == "auto" and HELIX_ENABLED:
        try:
            result = helix_fn()
            result["source"] = "公式Helix API"
            return result
        except Exception:
            pass  # GraphQLへフォールバック（sourceで分かるようにする）
    try:
        result = gql_fn()
    except UpstreamError:
        raise
    except Exception as e:
        raise UpstreamError(f"{label}の取得に失敗しました（{type(e).__name__}）")
    if route == "gql":
        result["source"] = "公開GraphQL（固定）"
    else:
        result["source"] = ("公開GraphQL（キー無しフォールバック）"
                            if not HELIX_ENABLED else
                            "公開GraphQL（Helix失敗のため代替）")
    return result


def decapi_unavailable(label):
    """decapi優先では取れない項目を、空＋正直な注記で返す。"""
    return {"items": [], "cursor": "", "hasNext": False, "category": None,
            "channels": [], "categories": [],
            "source": "decapi.me優先（ライブ判定のみ）",
            "note": f"decapi優先では{label}を取得できません。"
                    "設定でデータ取得を「自動」か「公開GraphQL固定」に"
                    "切り替えてください"}


def api_streams(category_id="", cursor="", route="auto"):
    route = norm_route(route)
    key = f"streams:{route}:{category_id}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    if route == "decapi":
        result = decapi_unavailable("配信一覧")
    else:
        result = with_fallback(
            lambda: helix_streams(category_id, cursor),
            lambda: gql_streams(category_id=category_id, cursor=cursor),
            "配信一覧", route)
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 45)
    return result


def api_users(logins, route="auto"):
    route = norm_route(route)
    logins = [l for l in logins if LOGIN_RE.match(l)][:30]
    if not logins:
        raise ValueError("ログイン名が不正です")
    key = f"users:{route}:" + ",".join(sorted(logins))
    cached = cache_get(key)
    if cached:
        return cached
    if route == "decapi":
        items = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            items = list(pool.map(lambda l: _safe_decapi(l), logins))
        result = {"items": items,
                  "source": "decapi.me（ライブ判定のみ・優先設定）",
                  "note": "decapi優先のため、アイコン・フォロワー数・"
                          "サムネイルは取得できません"}
        result["helix"] = HELIX_ENABLED
        cache_set(key, result, 45)
        return result
    try:
        result = with_fallback(lambda: {"items": helix_users(logins)},
                               lambda: {"items": gql_users(logins)},
                               "チャンネル情報", route)
    except UpstreamError:
        if route in ("gql", "helix"):
            raise
        # 最終フォールバック: decapi.me でライブ判定だけ返す
        items = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            items = list(pool.map(
                lambda l: _safe_decapi(l), logins))
        result = {"items": items,
                  "source": "decapi.me（ライブ判定のみ・最終フォールバック）"}
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 45)
    return result


def _safe_decapi(login):
    try:
        return decapi_user(login)
    except Exception:
        return {"login": login, "displayName": login, "avatar": "",
                "banner": "", "description": "", "followers": None,
                "stream": None, "unknown": True}


def api_home(route="auto"):
    route = norm_route(route)
    key = f"home:{route}"
    cached = cache_get(key)
    if cached:
        return cached
    members = api_users([m["login"] for m in DOROKUSA], route)["items"]
    by_login = {m["login"]: m for m in members}
    dorokusa = []
    for m in DOROKUSA:
        item = dict(by_login.get(m["login"]) or
                    {"login": m["login"], "displayName": m["label"],
                     "avatar": "", "stream": None})
        item["label"] = m["label"]
        dorokusa.append(item)
    # 配信中を先に（視聴者数順）、オフラインは後ろ
    dorokusa.sort(key=lambda m: (0, -(m["stream"]["viewers"] or 0))
                  if m.get("stream") else (1, 0))
    streams = api_streams(route=route)
    result = {
        "dorokusa": dorokusa,
        "streams": streams["items"],
        "cursor": streams["cursor"], "hasNext": streams["hasNext"],
        "source": streams["source"], "helix": HELIX_ENABLED,
        "note": streams.get("note", ""),
    }
    cache_set(key, result, 45)
    return result


def api_search(q, route="auto"):
    route = norm_route(route)
    q = q.strip()
    if not q:
        raise ValueError("検索ワードが空です")
    key = f"search:{route}:{q}"
    cached = cache_get(key)
    if cached:
        return cached
    result = (decapi_unavailable("検索") if route == "decapi" else
              with_fallback(lambda: helix_search(q),
                            lambda: gql_search(q), "検索", route))
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 120)
    return result


def api_categories(cursor="", route="auto"):
    route = norm_route(route)
    key = f"categories:{route}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = (decapi_unavailable("カテゴリ一覧") if route == "decapi" else
              with_fallback(lambda: helix_categories(cursor),
                            lambda: gql_categories(cursor), "カテゴリ", route))
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 300)
    return result


def api_channel(login, route="auto"):
    result = api_users([login], route)
    item = result["items"][0]
    if item.get("notFound"):
        raise UpstreamError("チャンネルが見つかりませんでした")
    item = dict(item)
    item["source"] = result["source"]
    item["helix"] = HELIX_ENABLED
    return item


def api_channel_videos(login, cursor="", route="auto"):
    route = norm_route(route)
    key = f"videos:{route}:{login}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = (decapi_unavailable("VOD一覧") if route == "decapi" else
              with_fallback(lambda: helix_channel_videos(login, cursor),
                            lambda: gql_channel_videos(login, cursor),
                            "VOD一覧", route))
    cache_set(key, result, 180)
    return result


def api_channel_clips(login, period="week", cursor="", route="auto"):
    route = norm_route(route)
    if period not in CLIP_PERIODS:
        period = "week"
    key = f"clips:{route}:{login}:{period}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = (decapi_unavailable("クリップ一覧") if route == "decapi" else
              with_fallback(lambda: helix_channel_clips(login, period, cursor),
                            lambda: gql_channel_clips(login, period, cursor),
                            "クリップ一覧", route))
    cache_set(key, result, 180)
    return result


def api_video(video_id, route="auto"):
    route = norm_route(route)
    key = f"video:{route}:{video_id}"
    cached = cache_get(key)
    if cached:
        return cached
    if route == "decapi":
        raise UpstreamError("decapi優先ではVOD情報を取得できません。"
                            "設定でデータ取得を「自動」か"
                            "「公開GraphQL固定」に切り替えてください")
    result = with_fallback(lambda: {"item": helix_video(video_id)},
                           lambda: {"item": gql_video(video_id)}, "VOD情報",
                           route)
    cache_set(key, result, 300)
    return result


def api_clip(slug, route="auto"):
    route = norm_route(route)
    key = f"clip:{route}:{slug}"
    cached = cache_get(key)
    if cached:
        return cached
    if route == "decapi":
        raise UpstreamError("decapi優先ではクリップ情報を取得できません。"
                            "設定でデータ取得を「自動」か"
                            "「公開GraphQL固定」に切り替えてください")
    result = with_fallback(lambda: {"item": helix_clip(slug)},
                           lambda: {"item": gql_clip(slug)}, "クリップ情報",
                           route)
    cache_set(key, result, 300)
    return result


def api_video_comments(video_id, offset, route="auto"):
    route = norm_route(route)
    # チャットリプレイはHelix/decapiに無いためGraphQLのみ（正直に明記）
    if route in ("helix", "decapi"):
        raise UpstreamError(
            "チャットリプレイは公開GraphQLでしか取得できません。"
            "設定でデータ取得を「自動」か「公開GraphQL固定」に"
            "切り替えると表示されます")
    offset = max(0, int(offset or 0))
    key = f"vcomments:{video_id}:{offset // 10}"
    cached = cache_get(key)
    if cached:
        return cached
    try:
        result = gql_video_comments(video_id, offset)
    except UpstreamError:
        raise
    except Exception as e:
        raise UpstreamError(f"チャットリプレイ取得に失敗しました"
                            f"（{type(e).__name__}）")
    result["source"] = "公開GraphQL video.comments（offset方式）"
    cache_set(key, result, 600)
    return result



# ---------- 画像プロキシ（サムネイル/アイコンを自サーバー経由に） ----------

IMG_HOSTS = ("static-cdn.jtvnw.net", "vod-secure.twitch.tv",
             "clips-media-assets2.twitch.tv")
IMG_MAX_BYTES = 6 * 1024 * 1024


def img_host_ok(host):
    host = (host or "").lower()
    return host in IMG_HOSTS or host.endswith(".jtvnw.net")


class _ImgRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        host = urllib.parse.urlparse(newurl).hostname or ""
        if not img_host_ok(host):
            raise UpstreamError("許可されていない画像ホストへの"
                                "リダイレクトです")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def fetch_image(url):
    parsed = urllib.parse.urlparse(url or "")
    if parsed.scheme != "https" or not img_host_ok(parsed.hostname):
        raise ValueError("許可されていない画像URLです"
                         "（Twitchの画像ホストのみ経由できます）")
    req = urllib.request.Request(url, headers={"User-Agent": UA,
                                               "Accept": "image/*"})
    opener = urllib.request.build_opener(_ImgRedirectHandler)
    with opener.open(req, timeout=15) as res:
        ctype = (res.headers.get("Content-Type") or "").split(";")[0].strip()
        if not ctype.startswith("image/"):
            raise UpstreamError(f"画像ではない応答です（{ctype or '不明'}）")
        body = res.read(IMG_MAX_BYTES + 1)
        if len(body) > IMG_MAX_BYTES:
            raise UpstreamError("画像が大きすぎます")
        return ctype, body


# ---------- チャット中継（自サーバー経由SSE） ----------

IRC_HOST = "irc-ws.chat.twitch.tv"
IRC_PORT = 443
PRIVMSG_RE = re.compile(r"^(?:@([^ ]+) )?:([^!]+)![^ ]+ PRIVMSG #[^ ]+ :(.*)$")


def _irc_unescape(value):
    return (value.replace("\\s", " ").replace("\\:", ";")
            .replace("\\\\", "\\"))


def parse_irc_privmsg(line):
    m = PRIVMSG_RE.match(line)
    if not m:
        return None
    tags = {}
    if m.group(1):
        for kv in m.group(1).split(";"):
            i = kv.find("=")
            if i > 0:
                tags[kv[:i]] = _irc_unescape(kv[i + 1:])
    return {"name": tags.get("display-name") or m.group(2),
            "text": m.group(3), "color": tags.get("color") or ""}


class ChatWS:
    """wss://irc-ws.chat.twitch.tv:443 への最小WebSocketクライアント。

    標準ライブラリのみ。443番なので、6697番の素のIRCより
    フィルタに塞がれにくい。環境変数 https_proxy があれば
    HTTP CONNECT トンネル経由でつなぐ（Render本番では通常なし）。
    """

    def __init__(self, login):
        raw = self._tcp_connect()
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw, server_hostname=IRC_HOST)
        self.sock.settimeout(10)
        key = base64.b64encode(secrets.token_bytes(16)).decode()
        self.sock.sendall((
            f"GET / HTTP/1.1\r\nHost: {IRC_HOST}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
            "Origin: https://www.twitch.tv\r\n\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocketハンドシェイク失敗")
            buf += chunk
        head, self.buf = buf.split(b"\r\n\r\n", 1)
        if b" 101" not in head.split(b"\r\n")[0]:
            raise ConnectionError("WebSocket接続を拒否されました: " +
                                  head.split(b"\r\n")[0].decode(
                                      "utf-8", "replace")[:80])
        self.sock.settimeout(5)
        self.frag = b""
        nick = "justinfan" + str(secrets.randbelow(89999) + 10000)
        self.send_text("CAP REQ :twitch.tv/tags twitch.tv/commands")
        self.send_text("PASS SCHMOOPIIE")
        self.send_text(f"NICK {nick}")
        self.send_text(f"JOIN #{login}")

    @staticmethod
    def _tcp_connect():
        proxy = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
        if proxy:
            u = urllib.parse.urlparse(proxy)
            if u.hostname:
                sock = socket.create_connection((u.hostname, u.port or 3128),
                                                timeout=12)
                lines = [f"CONNECT {IRC_HOST}:{IRC_PORT} HTTP/1.1",
                         f"Host: {IRC_HOST}:{IRC_PORT}"]
                if u.username:
                    cred = f"{urllib.parse.unquote(u.username)}:" \
                           f"{urllib.parse.unquote(u.password or '')}"
                    lines.append("Proxy-Authorization: Basic " +
                                 base64.b64encode(cred.encode()).decode())
                sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
                resp = b""
                sock.settimeout(12)
                while b"\r\n\r\n" not in resp:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise ConnectionError("プロキシ接続失敗")
                    resp += chunk
                if b" 200" not in resp.split(b"\r\n")[0]:
                    raise ConnectionError("プロキシCONNECT拒否: " +
                                          resp.split(b"\r\n")[0].decode(
                                              "utf-8", "replace")[:80])
                return sock
        return socket.create_connection((IRC_HOST, IRC_PORT), timeout=12)

    def send_text(self, text):
        payload = text.encode()
        mask = secrets.token_bytes(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        n = len(payload)
        if n < 126:
            head = bytes([0x81, 0x80 | n])
        elif n < 65536:
            head = bytes([0x81, 0x80 | 126]) + n.to_bytes(2, "big")
        else:
            head = bytes([0x81, 0x80 | 127]) + n.to_bytes(8, "big")
        self.sock.sendall(head + mask + masked)

    def _send_frame(self, opcode, payload=b""):
        mask = secrets.token_bytes(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes([0x80 | opcode, 0x80 | len(payload)]) +
                          mask + masked)

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("チャット接続が閉じられました")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv_text(self):
        """テキストメッセージを1件返す。タイムアウト時は None。"""
        while True:
            try:
                head = self._read_exact(2)
            except socket.timeout:
                return None
            fin = head[0] & 0x80
            opcode = head[0] & 0x0F
            masked = head[1] & 0x80
            length = head[1] & 0x7F
            if length == 126:
                length = int.from_bytes(self._read_exact(2), "big")
            elif length == 127:
                length = int.from_bytes(self._read_exact(8), "big")
            mask = self._read_exact(4) if masked else None
            payload = self._read_exact(length) if length else b""
            if mask:
                payload = bytes(b ^ mask[i % 4]
                                for i, b in enumerate(payload))
            if opcode == 0x9:      # ping -> pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0x8:      # close
                raise ConnectionError("チャット接続が閉じられました")
            if opcode in (0x1, 0x2, 0x0):
                self.frag += payload
                if fin:
                    text = self.frag.decode("utf-8", "replace")
                    self.frag = b""
                    return text
            # その他（pong等）は読み捨て

    def close(self):
        try:
            self._send_frame(0x8)
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


# ---------- 認証（前作と同じ共通パスワード方式） ----------

class ChatHub:
    """わかめtube式コメント中継。

    サーバー側でTwitch IRCへ匿名接続し続け、受信コメントを
    チャンネルごとのリングバッファに溜める。ブラウザは自サーバーの
    /api/chat-poll へ普通のHTTPS GETを繰り返すだけなので、
    Twitch系ホストやWebSocket/SSEがブロックされる回線でも、
    自サーバー（onrender.com等）が開ける限りコメントが流れる。
    誰もポーリングしなくなったら上流接続を閉じる。
    """

    IDLE_LIMIT = 120  # 秒。これ以上ポーリングが無ければ上流を切る

    def __init__(self):
        self.lock = threading.Lock()
        self.channels = {}  # login -> dict(msgs, seq, last_poll, state)

    def poll(self, login, since):
        now = time.time()
        with self.lock:
            ch = self.channels.get(login)
            if ch is None:
                ch = {"msgs": deque(maxlen=600), "seq": 0,
                      "last_poll": now, "state": "connecting"}
                self.channels[login] = ch
                threading.Thread(target=self._run, args=(login,),
                                 daemon=True).start()
            ch["last_poll"] = now
            msgs = [m for m in ch["msgs"] if m["seq"] > since]
            return {"seq": ch["seq"], "state": ch["state"],
                    "messages": msgs[-200:]}

    def _run(self, login):
        attempt = 0
        while True:
            with self.lock:
                ch = self.channels.get(login)
                if ch is None or time.time() - ch["last_poll"] > self.IDLE_LIMIT:
                    self.channels.pop(login, None)
                    return
            sock = None
            try:
                sock = ChatWS(login)
                attempt = 0
                with self.lock:
                    if login in self.channels:
                        self.channels[login]["state"] = "receiving"
                while True:
                    with self.lock:
                        ch = self.channels.get(login)
                        if ch is None or \
                                time.time() - ch["last_poll"] > self.IDLE_LIMIT:
                            self.channels.pop(login, None)
                            return
                    text = sock.recv_text()
                    if not text:
                        continue
                    for line in text.split("\r\n"):
                        if not line:
                            continue
                        if line.startswith("PING"):
                            sock.send_text("PONG :tmi.twitch.tv")
                            continue
                        msg = parse_irc_privmsg(line)
                        if msg:
                            with self.lock:
                                ch = self.channels.get(login)
                                if ch is None:
                                    return
                                ch["seq"] += 1
                                msg = dict(msg, seq=ch["seq"])
                                ch["msgs"].append(msg)
            except Exception:  # noqa: BLE001
                attempt += 1
                with self.lock:
                    if login in self.channels:
                        self.channels[login]["state"] = "reconnecting"
                time.sleep(min(15, 2 * attempt))
            finally:
                if sock is not None:
                    try:
                        sock.close()
                    except Exception:
                        pass


CHAT_HUB = ChatHub()


def make_token(remember):
    exp = int(time.time()) + (60 * 60 * 24 * 30 if remember else 60 * 60 * 12)
    payload = f"{exp}.{secrets.token_hex(8)}"
    sig = hmac.new(SECRET, payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}", exp


def check_token(token):
    try:
        exp_s, _nonce, sig = token.split(".")
        payload = f"{exp_s}.{_nonce}"
        expected = hmac.new(SECRET, payload.encode(), hashlib.sha256).hexdigest()
        return hmac.compare_digest(sig, expected) and int(exp_s) > time.time()
    except Exception:
        return False


class Handler(BaseHTTPRequestHandler):
    server_version = "DowaTwitch/1.0"

    def log_message(self, fmt, *args):
        pass

    def send_json(self, obj, status=200, extra_headers=None):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > 100_000:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8", "replace"))
        except Exception:
            return {}

    def authed(self):
        cookie = self.headers.get("Cookie") or ""
        for part in cookie.split(";"):
            part = part.strip()
            if part.startswith("dowa_auth="):
                return check_token(part[len("dowa_auth="):])
        return False

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path, qs = parsed.path, urllib.parse.parse_qs(parsed.query)
        try:
            if path in ("/", "/index.html"):
                return self.serve_index()
            if path == "/hls.min.js":
                body = (BASE / "hls.min.js").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type",
                                 "application/javascript; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "public, max-age=86400")
                self.end_headers()
                self.wfile.write(body)
                return
            if path == "/healthz":
                return self.send_json({"ok": True, "app": "dowa-w-twitch",
                                       "helix": HELIX_ENABLED})
            if path == "/api/session":
                return self.send_json({"authed": self.authed(),
                                       "helix": HELIX_ENABLED})
            if path.startswith("/api/"):
                if not self.authed():
                    return self.send_json({"error": "ログインが必要です"}, 401)
                return self.handle_api(path, qs)
            return self.send_json({"error": "not found"}, 404)
        except UpstreamError as e:
            return self.send_json({"error": str(e)}, 502)
        except ValueError as e:
            return self.send_json({"error": str(e)}, 400)
        except BrokenPipeError:
            pass
        except Exception as e:  # noqa: BLE001
            return self.send_json({"error": f"サーバーエラー: {e}"}, 500)

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/login":
            body = self.read_json()
            pw = str(body.get("password", ""))
            remember = bool(body.get("remember"))
            if hmac.compare_digest(pw, PASSWORD):
                token, exp = make_token(remember)
                max_age = exp - int(time.time())
                cookie = (f"dowa_auth={token}; Path=/; HttpOnly; SameSite=Lax; "
                          f"Max-Age={max_age}")
                return self.send_json({"ok": True},
                                      extra_headers={"Set-Cookie": cookie})
            time.sleep(0.6)
            return self.send_json({"error": "パスワードが違います"}, 401)
        if parsed.path == "/api/logout":
            return self.send_json(
                {"ok": True},
                extra_headers={"Set-Cookie":
                               "dowa_auth=; Path=/; HttpOnly; Max-Age=0"})
        return self.send_json({"error": "not found"}, 404)

    def handle_api(self, path, qs):
        def q(name, default=""):
            return (qs.get(name) or [default])[0]

        # データ取得サーバー切替（どわーw tube式: 自動=順に試して失敗したら次）
        route = norm_route(self.headers.get("X-Dowa-Route") or q("route", ""))
        if path == "/api/home":
            return self.send_json(api_home(route))
        if path == "/api/streams":
            category = q("category", "")
            if category and not ID_RE.match(category):
                raise ValueError("カテゴリIDが不正です")
            return self.send_json(api_streams(category, q("cursor", ""),
                                              route))
        if path == "/api/categories":
            return self.send_json(api_categories(q("cursor", ""), route))
        if path == "/api/search":
            return self.send_json(api_search(q("q", ""), route))
        if path == "/api/users":
            logins = [l.strip().lower()
                      for l in q("logins", "").split(",") if l.strip()]
            return self.send_json(api_users(logins, route))
        if path == "/api/img":
            return self.serve_image(q("url", ""))
        if path == "/api/chat-stream":
            login = q("channel", "").strip().lower()
            if not LOGIN_RE.match(login):
                raise ValueError("チャンネル名が不正です")
            return self.serve_chat_stream(login)
        if path == "/api/hls":
            # わかめtube式: トークン取得→マスタープレイリストを中継
            login = q("channel", "").strip().lower()
            vod_id = q("vod", "").strip()
            if login and LOGIN_RE.match(login):
                return self.serve_manifest(usher_url(login=login))
            if vod_id and re.fullmatch(r"\d{1,20}", vod_id):
                return self.serve_manifest(usher_url(vod_id=vod_id))
            raise ValueError("チャンネル名かVOD IDが不正です")
        if path == "/api/hls-proxy":
            return self.serve_manifest(q("u", ""))
        if path == "/api/chat-poll":
            # わかめtube式: 自サーバーが溜めたコメントを普通のGETで返す
            login = q("channel", "").strip().lower()
            if not LOGIN_RE.match(login):
                raise ValueError("チャンネル名が不正です")
            try:
                since = max(0, int(q("since", "0")))
            except ValueError:
                since = 0
            return self.send_json(CHAT_HUB.poll(login, since))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})", path)
        if m:
            return self.send_json(api_channel(m.group(1), route))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})/videos", path)
        if m:
            return self.send_json(api_channel_videos(m.group(1),
                                                     q("cursor", ""), route))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})/clips", path)
        if m:
            return self.send_json(api_channel_clips(
                m.group(1), q("period", "week"), q("cursor", ""), route))
        m = re.fullmatch(r"/api/video/(\d{1,20})", path)
        if m:
            return self.send_json(api_video(m.group(1), route))
        m = re.fullmatch(r"/api/video/(\d{1,20})/comments", path)
        if m:
            return self.send_json(api_video_comments(
                m.group(1), q("offset", "0"), route))
        m = re.fullmatch(r"/api/video/(\d{1,20})/heatmap", path)
        if m:
            return self.send_json(api_video_heatmap(
                m.group(1), q("duration", "0"), route))
        m = re.fullmatch(r"/api/clip/([A-Za-z0-9_-]{1,120})", path)
        if m:
            return self.send_json(api_clip(m.group(1), route))
        return self.send_json({"error": "not found"}, 404)

    def serve_manifest(self, url):
        body = fetch_manifest(url).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/vnd.apple.mpegurl")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def serve_image(self, url):
        ctype, body = fetch_image(url)
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "private, max-age=3600")
        self.end_headers()
        self.wfile.write(body)

    def serve_chat_stream(self, login):
        """Twitch IRCへ匿名接続し、チャットをSSEで中継する。

        スマホ等で irc-ws.chat.twitch.tv がブロックされる環境向け。
        クライアント切断で上流接続も必ず閉じる。
        """
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        def send(event, obj):
            data = json.dumps(obj, ensure_ascii=False)
            self.wfile.write(f"event: {event}\ndata: {data}\n\n".encode())
            self.wfile.flush()

        deadline = time.time() + 6 * 3600
        attempt = 0
        while time.time() < deadline:
            sock = None
            try:
                send("status", {"state": "connecting", "channel": login})
                sock = ChatWS(login)
                attempt = 0
                send("status", {"state": "connected", "channel": login})
                last_ping = time.time()
                while time.time() < deadline:
                    text = sock.recv_text()
                    if text:
                        for line in text.split("\r\n"):
                            if not line:
                                continue
                            if line.startswith("PING"):
                                sock.send_text("PONG :tmi.twitch.tv")
                                continue
                            if " 366 " in line:
                                send("status", {"state": "receiving",
                                                "channel": login})
                                continue
                            msg = parse_irc_privmsg(line)
                            if msg:
                                send("chat", msg)
                    if time.time() - last_ping >= 15:
                        self.wfile.write(b": heartbeat\n\n")
                        self.wfile.flush()
                        last_ping = time.time()
            except (BrokenPipeError, ConnectionResetError):
                break  # ブラウザ側が閉じた
            except Exception as e:  # noqa: BLE001
                attempt += 1
                try:
                    send("status", {"state": "reconnecting",
                                    "channel": login,
                                    "error": type(e).__name__})
                except Exception:
                    break
                time.sleep(min(15, 2 * attempt))
            finally:
                if sock is not None:
                    try:
                        sock.close()
                    except Exception:
                        pass

    def serve_index(self):
        index = BASE / "index.html"
        if not index.exists():
            return self.send_json({"error": "index.html がありません"}, 500)
        body = index.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)


class Server(ThreadingHTTPServer):
    daemon_threads = True


if __name__ == "__main__":
    mode = "Helix公式API" if HELIX_ENABLED else "キー無し（公開GraphQL）"
    print(f"どわーwツイッチ 起動: http://0.0.0.0:{PORT}  データ取得={mode}")
    Server(("0.0.0.0", PORT), Handler).serve_forever()
