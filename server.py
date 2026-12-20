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
VODチャットリプレイは GraphQL の video.comments（offset指定）で取得する。
  ※ cursorページングは integrity check で弾かれるため offset 方式のみ。

起動:  python3 server.py            （PORT環境変数、既定 8000）
パスワード: 環境変数 DOWA_PASSWORD（未設定時の初期値は README 参照）
"""
import hashlib
import hmac
import json
import os
import re
import secrets
import time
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


def api_video_heatmap(video_id, duration):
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

def with_fallback(helix_fn, gql_fn, label):
    """Helix優先、失敗したらGraphQL。どちらで取れたか source に明記する。"""
    if HELIX_ENABLED:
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
    result["source"] = ("公開GraphQL（キー無しフォールバック）"
                        if not HELIX_ENABLED else
                        "公開GraphQL（Helix失敗のため代替）")
    return result


def api_streams(category_id="", cursor=""):
    key = f"streams:{category_id}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(
        lambda: helix_streams(category_id, cursor),
        lambda: gql_streams(category_id=category_id, cursor=cursor),
        "配信一覧")
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 45)
    return result


def api_users(logins):
    logins = [l for l in logins if LOGIN_RE.match(l)][:30]
    if not logins:
        raise ValueError("ログイン名が不正です")
    key = "users:" + ",".join(sorted(logins))
    cached = cache_get(key)
    if cached:
        return cached
    try:
        result = with_fallback(lambda: {"items": helix_users(logins)},
                               lambda: {"items": gql_users(logins)},
                               "チャンネル情報")
    except UpstreamError:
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


def api_home():
    key = "home"
    cached = cache_get(key)
    if cached:
        return cached
    members = api_users([m["login"] for m in DOROKUSA])["items"]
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
    streams = api_streams()
    result = {
        "dorokusa": dorokusa,
        "streams": streams["items"],
        "cursor": streams["cursor"], "hasNext": streams["hasNext"],
        "source": streams["source"], "helix": HELIX_ENABLED,
    }
    cache_set(key, result, 45)
    return result


def api_search(q):
    q = q.strip()
    if not q:
        raise ValueError("検索ワードが空です")
    key = f"search:{q}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: helix_search(q),
                           lambda: gql_search(q), "検索")
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 120)
    return result


def api_categories(cursor=""):
    key = f"categories:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: helix_categories(cursor),
                           lambda: gql_categories(cursor), "カテゴリ")
    result["helix"] = HELIX_ENABLED
    cache_set(key, result, 300)
    return result


def api_channel(login):
    result = api_users([login])
    item = result["items"][0]
    if item.get("notFound"):
        raise UpstreamError("チャンネルが見つかりませんでした")
    item = dict(item)
    item["source"] = result["source"]
    item["helix"] = HELIX_ENABLED
    return item


def api_channel_videos(login, cursor=""):
    key = f"videos:{login}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: helix_channel_videos(login, cursor),
                           lambda: gql_channel_videos(login, cursor),
                           "VOD一覧")
    cache_set(key, result, 180)
    return result


def api_channel_clips(login, period="week", cursor=""):
    if period not in CLIP_PERIODS:
        period = "week"
    key = f"clips:{login}:{period}:{cursor}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: helix_channel_clips(login, period, cursor),
                           lambda: gql_channel_clips(login, period, cursor),
                           "クリップ一覧")
    cache_set(key, result, 180)
    return result


def api_video(video_id):
    key = f"video:{video_id}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: {"item": helix_video(video_id)},
                           lambda: {"item": gql_video(video_id)}, "VOD情報")
    cache_set(key, result, 300)
    return result


def api_clip(slug):
    key = f"clip:{slug}"
    cached = cache_get(key)
    if cached:
        return cached
    result = with_fallback(lambda: {"item": helix_clip(slug)},
                           lambda: {"item": gql_clip(slug)}, "クリップ情報")
    cache_set(key, result, 300)
    return result


def api_video_comments(video_id, offset):
    # チャットリプレイはHelixに無いためGraphQLのみ（正直にsourceへ明記）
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


# ---------- 認証（前作と同じ共通パスワード方式） ----------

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

        if path == "/api/home":
            return self.send_json(api_home())
        if path == "/api/streams":
            category = q("category", "")
            if category and not ID_RE.match(category):
                raise ValueError("カテゴリIDが不正です")
            return self.send_json(api_streams(category, q("cursor", "")))
        if path == "/api/categories":
            return self.send_json(api_categories(q("cursor", "")))
        if path == "/api/search":
            return self.send_json(api_search(q("q", "")))
        if path == "/api/users":
            logins = [l.strip().lower()
                      for l in q("logins", "").split(",") if l.strip()]
            return self.send_json(api_users(logins))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})", path)
        if m:
            return self.send_json(api_channel(m.group(1)))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})/videos", path)
        if m:
            return self.send_json(api_channel_videos(m.group(1),
                                                     q("cursor", "")))
        m = re.fullmatch(r"/api/channel/([a-z0-9_]{1,30})/clips", path)
        if m:
            return self.send_json(api_channel_clips(
                m.group(1), q("period", "week"), q("cursor", "")))
        m = re.fullmatch(r"/api/video/(\d{1,20})", path)
        if m:
            return self.send_json(api_video(m.group(1)))
        m = re.fullmatch(r"/api/video/(\d{1,20})/comments", path)
        if m:
            return self.send_json(api_video_comments(
                m.group(1), q("offset", "0")))
        m = re.fullmatch(r"/api/video/(\d{1,20})/heatmap", path)
        if m:
            return self.send_json(api_video_heatmap(
                m.group(1), q("duration", "0")))
        m = re.fullmatch(r"/api/clip/([A-Za-z0-9_-]{1,120})", path)
        if m:
            return self.send_json(api_clip(m.group(1)))
        return self.send_json({"error": "not found"}, 404)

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


if __name__ == "__main__":
    mode = "Helix公式API" if HELIX_ENABLED else "キー無し（公開GraphQL）"
    print(f"どわーwツイッチ 起動: http://0.0.0.0:{PORT}  データ取得={mode}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
