"""卫视备用线路 provider —— GITV 1080p 直链（免 DRM、无登录、无设备依赖）。

线路定位：卫视频道主线路为央视频网页版（DRM）或歌华；GITV 作为卫视备用线路，
在主线路不可用时优先于歌华/JCE/BK/时移直播尝试，也可被动态选线按评分选用。
覆盖 32 路省级/城市卫视 + CETV-1（央视不接，保持现网设备协议高码率线路）。

上游流程：
- 直链固定为 http://shangyan-livod-cdn.cmsrict.com/gitv_live/<目录>/<目录>.m3u8；
- 媒体播放列表为 10s 分片滑动窗口，分片是相对路径（如 c001_1798780708_1798780718.ts）；
- 分片经网关 /gitv_s/<id>.ts 中转并带内存缓存（按路径令牌注册，刷新播放列表时
  只更新令牌地址，下发给播放器的 URL 稳定不变），支持 Range 切片。

对外接口（与 providers/gehuaws.py 对齐，供主程序调用）：
    CHANNELS                         {频道slug: (频道名, 上游 m3u8 地址)}
    has_channel(slug)                -> bool
    playlist_for(slug, proto, host)  -> 重写后的 m3u8（分片指向网关 /gitv_s/<id>.ts）
    segment(token, range_header=None)-> (status, ctype, bytes, headers) | None
    status()                         -> dict
"""
from __future__ import annotations

import collections
import hashlib
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PLAYLIST_TIMEOUT = 8.0
SEGMENT_TIMEOUT = 15.0
PLAYLIST_CACHE_TTL = 1.0
TOKEN_TTL = 7200.0
TOKEN_MAX = 8000
SEG_CACHE_TTL = 180.0
SEG_CACHE_MAX_BYTES = 96 * 1024 * 1024
PLAYLIST_MAX_BYTES = 512 * 1024
SEGMENT_MAX_BYTES = 40 * 1024 * 1024
REQUEST_HEADERS = {'User-Agent': 'Mozilla/5.0', 'Accept': '*/*'}

_BASE = 'http://shangyan-livod-cdn.cmsrict.com/gitv_live/'

def _u(path):
    return _BASE + path

# GITV 卫视/教育直链（32 路卫视 + CETV-1；20270101 全量实测 33/33 可播）
CHANNELS = {
    'bjws': ('北京卫视', _u('G_BEIJING-HQ/G_BEIJING-HQ.m3u8')),
    'tjws': ('天津卫视', _u('G_TIANJIN-HQ/G_TIANJIN-HQ.m3u8')),
    'hebws': ('河北卫视', _u('G_HEBEI-HQ/G_HEBEI-HQ.m3u8')),
    'shanxiws': ('山西卫视', _u('SXWS/SXWS.m3u8')),
    'nmgws': ('内蒙古卫视', _u('G_NEIMENGGU/G_NEIMENGGU.m3u8')),
    'lnws': ('辽宁卫视', _u('G_LIAONING-HQ/G_LIAONING-HQ.m3u8')),
    'jlws': ('吉林卫视', _u('G_JILIN-HQ/G_JILIN-HQ.m3u8')),
    'hljws': ('黑龙江卫视', _u('G_HEILONGJIANG-HQ/G_HEILONGJIANG-HQ.m3u8')),
    'dfws': ('东方卫视', _u('G_DONGFANG-HQ/G_DONGFANG-HQ.m3u8')),
    'jsws': ('江苏卫视', _u('G_JIANGSU-HQ/G_JIANGSU-HQ.m3u8')),
    'zjws': ('浙江卫视', _u('G_ZHEJIANG-HQ/G_ZHEJIANG-HQ.m3u8')),
    'ahws': ('安徽卫视', _u('G_ANHUI-HQ/G_ANHUI-HQ.m3u8')),
    'dnws': ('东南卫视', _u('G_DONGNAN-HQ/G_DONGNAN-HQ.m3u8')),
    'jxws': ('江西卫视', _u('G_JIANGXI-HQ/G_JIANGXI-HQ.m3u8')),
    'sdws': ('山东卫视', _u('G_SHANDONG-HQ/G_SHANDONG-HQ.m3u8')),
    'henanws': ('河南卫视', _u('G_HENAN-HQ/G_HENAN-HQ.m3u8')),
    'hbws': ('湖北卫视', _u('G_HUBEI-HQ/G_HUBEI-HQ.m3u8')),
    'hnws': ('湖南卫视', _u('G_HUNAN-HQ/G_HUNAN-HQ.m3u8')),
    'gdws': ('广东卫视', _u('G_GUANGDONG-HQ/G_GUANGDONG-HQ.m3u8')),
    'gxws': ('广西卫视', _u('G_GUANGXI-HQ/G_GUANGXI-HQ.m3u8')),
    'hainanws': ('海南卫视', _u('G_HAINAN-HQ/G_HAINAN-HQ.m3u8')),
    'cqws': ('重庆卫视', _u('G_CHONGQING-HQ/G_CHONGQING-HQ.m3u8')),
    'scws': ('四川卫视', _u('G_SICHUAN-HQ/G_SICHUAN-HQ.m3u8')),
    'gzws': ('贵州卫视', _u('G_GUIZHOU-HQ/G_GUIZHOU-HQ.m3u8')),
    'ynws': ('云南卫视', _u('G_YUNNAN-HQ/G_YUNNAN-HQ.m3u8')),
    'xizangws': ('西藏卫视', _u('G_XIZANG/G_XIZANG.m3u8')),
    'saxws': ('陕西卫视', _u('G_SHANXI-HQ/G_SHANXI-HQ.m3u8')),
    'gsws': ('甘肃卫视', _u('G_GANSU-HQ/G_GANSU-HQ.m3u8')),
    'qhws': ('青海卫视', _u('G_QINGHAI/G_QINGHAI.m3u8')),
    'nxws': ('宁夏卫视', _u('G_NINGXIA/G_NINGXIA.m3u8')),
    'xjws': ('新疆卫视', _u('G_XINJIANG/G_XINJIANG.m3u8')),
    'szws': ('深圳卫视', _u('G_SHENZHEN-HQ/G_SHENZHEN-HQ.m3u8')),
    'cetv1': ('CETV-1', _u('G_CETV-1-HQ/G_CETV-1-HQ.m3u8')),
}

_RANGE_RE = re.compile(r'bytes=(\d*)-(\d*)')
_lock = threading.RLock()
_pl_cache = {}            # (slug, proto, host) -> (text, at)
_tokens = {}              # token -> (url, expires_at)
_seg_cache = collections.OrderedDict()   # token -> (bytes, at)
_seg_cache_bytes = 0
_seg_inflight = {}        # token -> threading.Event
_seg_cache_lock = threading.Lock()
_last_ok = {}             # slug -> timestamp
_last_error = {}          # slug -> str
_last_ok_ts = 0.0
_last_err_ts = 0.0


class GitvError(RuntimeError):
    pass


def _opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def has_channel(slug):
    return slug in CHANNELS


def _register(token, url):
    now = time.time()
    with _lock:
        if token not in _tokens and len(_tokens) >= TOKEN_MAX:
            for key, value in list(_tokens.items()):
                if value[1] <= now:
                    _tokens.pop(key, None)
            if len(_tokens) >= TOKEN_MAX:
                _tokens.clear()
        _tokens[token] = (url, now + TOKEN_TTL)


def _lookup(token):
    now = time.time()
    with _lock:
        entry = _tokens.get(token)
        if entry and entry[1] <= now:
            _tokens.pop(token, None)
            entry = None
    return entry


def _fetch_text(url, timeout=PLAYLIST_TIMEOUT):
    req = urllib.request.Request(url, headers=REQUEST_HEADERS)
    with _opener().open(req, timeout=timeout) as resp:
        raw = resp.read(PLAYLIST_MAX_BYTES)
        final_url = resp.geturl()
        status = resp.status
    if status != 200:
        raise GitvError('上游返回 HTTP %s' % status)
    return raw.decode('utf-8', 'replace'), final_url


def _pick_variant(text):
    """master playlist 时选码率最高的子列表；媒体列表返回 None。"""
    lines = [s.strip() for s in text.splitlines() if s.strip()]
    best_uri, best_bw = None, -1
    for tag, uri in zip(lines, lines[1:]):
        if tag.startswith('#EXT-X-STREAM-INF:') and not uri.startswith('#'):
            m = re.search(r'(?:^|,)BANDWIDTH=(\d+)', tag.partition(':')[2])
            bw = int(m.group(1)) if m else 0
            if bw > best_bw:
                best_bw, best_uri = bw, uri
    return best_uri


def _fetch_playlist(slug):
    name, url = CHANNELS[slug]
    text, final_url = _fetch_text(url)
    if '#EXTM3U' not in text:
        raise GitvError('%s GITV 上游返回无效播放列表' % name)
    variant = _pick_variant(text)
    if variant:
        sub_url = urllib.parse.urljoin(final_url, variant)
        text, final_url = _fetch_text(sub_url)
        if '#EXTM3U' not in text:
            raise GitvError('%s GITV 子列表无效' % name)
    return text, final_url


def _rewrite_uri(raw, base_url, proto, host):
    raw = raw.strip()
    if not raw:
        return raw
    target = urllib.parse.urljoin(base_url, raw)
    if not target.startswith(('http://', 'https://')):
        return raw
    token = hashlib.md5(('gitv|' + target).encode('utf-8')).hexdigest()[:16]
    _register(token, target)
    return '%s://%s/gitv_s/%s.ts' % (proto, host, token)


def _rewrite_playlist(text, base_url, proto, host):
    out = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        out.append(s if s.startswith('#') else _rewrite_uri(s, base_url, proto, host))
    return '\n'.join(out) + '\n'


def playlist_for(slug, proto, host):
    global _last_ok_ts, _last_err_ts
    if slug not in CHANNELS:
        raise GitvError('该频道无 GITV 备用线路')
    key = (slug, proto, host)
    now = time.time()
    with _lock:
        cached = _pl_cache.get(key)
    if cached and now - cached[1] < PLAYLIST_CACHE_TTL:
        return cached[0]
    try:
        upstream, final_url = _fetch_playlist(slug)
        text = _rewrite_playlist(upstream, final_url, proto, host)
        if '#EXTINF:' not in text:
            raise GitvError('GITV 播放列表无分片')
    except Exception as exc:
        message = '%s: %s' % (type(exc).__name__, str(exc)[:100])
        with _lock:
            _last_error[slug] = message
            _last_err_ts = time.time()
        raise GitvError(message) from None
    with _lock:
        if len(_pl_cache) > 256:
            _pl_cache.clear()
        _pl_cache[key] = (text, time.time())
        _last_ok[slug] = time.time()
        _last_ok_ts = time.time()
        _last_error.pop(slug, None)
    return text


def _download_segment(url):
    req = urllib.request.Request(url, headers=REQUEST_HEADERS)
    with _opener().open(req, timeout=SEGMENT_TIMEOUT) as resp:
        data = resp.read(SEGMENT_MAX_BYTES + 1)
    if len(data) > SEGMENT_MAX_BYTES:
        raise GitvError('分片超过大小上限')
    return data


def _cache_get(token):
    now = time.time()
    with _seg_cache_lock:
        item = _seg_cache.get(token)
        if not item:
            return None
        if now - item[1] > SEG_CACHE_TTL:
            _seg_cache.pop(token, None)
            return None
        _seg_cache.move_to_end(token)
        return item[0]


def _cache_put(token, data):
    global _seg_cache_bytes
    with _seg_cache_lock:
        old = _seg_cache.pop(token, None)
        if old:
            _seg_cache_bytes -= len(old[0])
        _seg_cache[token] = (data, time.time())
        _seg_cache_bytes += len(data)
        while _seg_cache_bytes > SEG_CACHE_MAX_BYTES and _seg_cache:
            _key, value = _seg_cache.popitem(last=False)
            _seg_cache_bytes -= len(value[0])


def _segment_bytes(token):
    entry = _lookup(token)
    if not entry:
        return None
    cached = _cache_get(token)
    if cached is not None:
        return cached
    with _seg_cache_lock:
        ev = _seg_inflight.get(token)
        owner = ev is None
        if owner:
            ev = threading.Event()
            _seg_inflight[token] = ev
    if not owner:
        ev.wait(timeout=25.0)
        return _cache_get(token)
    try:
        latest = _lookup(token)
        url = latest[0] if latest else entry[0]
        data = _download_segment(url)
        if len(data) < 188 or data[:1] == b'<':
            raise GitvError('分片内容无效')
        _cache_put(token, data)
        return data
    finally:
        with _seg_cache_lock:
            _seg_inflight.pop(token, None)
        ev.set()


def _slice_range(data, range_header):
    if not range_header:
        return 200, data, {'Accept-Ranges': 'bytes'}
    m = _RANGE_RE.search(range_header)
    if not m:
        return 200, data, {'Accept-Ranges': 'bytes'}
    total = len(data)
    start_s, end_s = m.group(1), m.group(2)
    if start_s == '' and end_s == '':
        return 200, data, {'Accept-Ranges': 'bytes'}
    if start_s == '':
        length = int(end_s)
        start = max(0, total - length)
        end = total - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s else total - 1
    end = min(end, total - 1)
    if start > end or start >= total:
        return 416, b'', {'Content-Range': 'bytes */%d' % total, 'Accept-Ranges': 'bytes'}
    chunk = data[start:end + 1]
    return 206, chunk, {'Content-Range': 'bytes %d-%d/%d' % (start, end, total),
                        'Accept-Ranges': 'bytes'}


def segment(token, range_header=None):
    try:
        data = _segment_bytes(token)
    except GitvError:
        return None
    except Exception:
        return None
    if not data:
        return None
    status, body, extra = _slice_range(data, range_header)
    return status, 'video/mp2t', body, extra


def status():
    now = time.time()
    with _lock:
        ok_cnt = len([1 for ts in _last_ok.values() if now - ts < 120])
        err_cnt = len(_last_error)
        last_error = next(reversed(_last_error.values()), '') if _last_error else ''
        ok_ts, err_ts = _last_ok_ts, _last_err_ts
    with _seg_cache_lock:
        cache_mb = round(_seg_cache_bytes / 1048576.0, 1)
    return {'provider': 'gitv', 'channels': len(CHANNELS), 'recent_ok': ok_cnt,
            'recent_err': err_cnt, 'seg_cache_mb': cache_mb, 'last_error': last_error,
            'last_ok_at': int(ok_ts), 'last_error_at': int(err_ts),
            'last_ok_age_sec': (int(now - ok_ts) if ok_ts else None),
            'last_error_age_sec': (int(now - err_ts) if err_ts else None)}
