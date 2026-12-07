"""
PikPak 分享連結 -> 分批轉存 -> 串流到 Google Drive -> 永久刪除 PikPak 副本

  python relay.py run          常駐執行直到全部完成;Drive/PikPak 滿了自動暫停並定時重試
  python relay.py run --once   只跑一輪(完成或暫停就結束,結束碼 0=完成 10=暫停)
  python relay.py scan         只列出待傳清單 pending.csv
  python relay.py status       顯示帳本統計
  python relay.py seed         只做帳本對帳

續跑設計:
  * 帳本 ledger.db 只在「Drive 上驗證大小無誤」之後才寫入,且只增不減。
  * 每輪開頭先拿 Drive 現況對帳(補記崩潰前已上傳完卻來不及記帳的檔案),
    再清空 PikPak 暫存資料夾(上次崩潰留下的轉存副本)。
  * relay.lock 確保同時只有一個實例;可放心用排程器每隔幾分鐘重新啟動。
  * 去重 = 檔名 + 大小完全相同。你從 Drive 刪掉的檔案,帳本仍記得,不會再下載。
"""
import asyncio
import fnmatch
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from collections import namedtuple
from pathlib import Path

HOME = Path(os.environ.get("RELAY_HOME") or Path(__file__).resolve().parent)
GB = 1024 ** 3
RELAY_DIR = "_relay_tmp"
Item = namedtuple("Item", "fid path name size")
log = logging.getLogger("relay")


class Pause(Exception):
    """空間滿或連續失敗:稍後可自動重試"""


class Fatal(Exception):
    """設定或 API 層級的問題:重試無用,直接停止"""


def load_cfg():
    cfg = json.loads((HOME / "config.json").read_text(encoding="utf-8"))
    defaults = dict(
        share_pass="", gdrive_remote="gdrive:", gdrive_dest="PikPak備份", gdrive_cap_gb=400,
        pikpak_reserve_gb=1.0, drive_safety_gb=2.0, batch_max_files=100,
        pause_sleep_min=30, error_retry_s=60, max_fail=3, retry_failed_after_h=24,
        restore_wait_s=300, root_scan_pages=20, rclone_flags=[],
    )
    for k, v in defaults.items():
        cfg.setdefault(k, v)
    return cfg


CFG = load_cfg()


# ------------------------------------------------------------ 單一實例鎖
_lock_fp = None


def acquire_lock():
    """取得鎖;行程不論如何結束(含被強制終止、斷電),作業系統都會釋放。"""
    global _lock_fp
    fp = open(HOME / "relay.lock", "a+")
    try:
        if os.name == "nt":
            import msvcrt
            fp.seek(0)
            msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fp.close()
        return False
    _lock_fp = fp
    return True


# ------------------------------------------------------------ 帳本
_db = None


def db():
    global _db
    if _db is None:
        _db = sqlite3.connect(HOME / "ledger.db", timeout=30)
        _db.execute("""CREATE TABLE IF NOT EXISTS ledger(
            name TEXT, size INTEGER, status TEXT, path TEXT, ts REAL, PRIMARY KEY(name, size))""")
        _db.execute("""CREATE TABLE IF NOT EXISTS fails(
            name TEXT, size INTEGER, n INTEGER, ts REAL, PRIMARY KEY(name, size))""")
        _db.commit()
    return _db


def known(name, size):
    return db().execute("SELECT 1 FROM ledger WHERE name=? AND size=?", (name, size)).fetchone() is not None


def mark(name, size, status, path=""):
    db().execute("INSERT OR REPLACE INTO ledger VALUES(?,?,?,?,?)", (name, size, status, path, time.time()))
    db().execute("DELETE FROM fails WHERE name=? AND size=?", (name, size))
    db().commit()


def fail_note(name, size):
    db().execute("""INSERT INTO fails VALUES(?,?,1,?)
                    ON CONFLICT(name,size) DO UPDATE SET n=n+1, ts=excluded.ts""", (name, size, time.time()))
    db().commit()


def fail_undo(keys):
    for name, size in keys:
        db().execute("UPDATE fails SET n=MAX(n-1,0) WHERE name=? AND size=?", (name, size))
    db().commit()


def fail_info(name, size):
    r = db().execute("SELECT n, ts FROM fails WHERE name=? AND size=?", (name, size)).fetchone()
    return r or (0, 0.0)


def load_ignore():
    f = HOME / "ignore.txt"
    if not f.exists():
        return []
    lines = f.read_text(encoding="utf-8").splitlines()
    return [l.strip() for l in lines if l.strip() and not l.lstrip().startswith("#")]


# ------------------------------------------------------------ rclone / Drive
def rclone(*args, ok=(0,)):
    r = subprocess.run(["rclone", *args], capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode not in ok:
        raise RuntimeError(f"rclone {args[0]} 失敗({r.returncode}): {r.stderr.strip()[-400:]}")
    return r


def dest(path=""):
    base = CFG["gdrive_remote"] + CFG["gdrive_dest"].strip("/")
    return f"{base}/{path}" if path else base


def drive_files():
    """目的資料夾內現有的所有檔案 [(相對路徑, 檔名, 大小)];資料夾不存在 -> []"""
    r = rclone("lsjson", "-R", "--files-only", "--no-mimetype", "--no-modtime", dest(), ok=(0, 3))
    if r.returncode == 3:
        return []
    return [(f["Path"], f["Name"], f["Size"]) for f in json.loads(r.stdout or "[]")]


def drive_used():
    r = rclone("size", "--json", dest(), ok=(0, 3))
    return 0 if r.returncode == 3 else int(json.loads(r.stdout)["bytes"])


def drive_free():
    try:
        info = json.loads(rclone("about", CFG["gdrive_remote"], "--json").stdout)
        return info.get("free")  # 無上限的帳號沒有此欄位
    except Exception as e:
        log.warning(f"rclone about 失敗,僅以 gdrive_cap_gb 為準: {e}")
        return None


def drive_room(used):
    """目前還能再寫入 Drive 多少位元組(used = 目的資料夾已用量)"""
    cap = int(CFG["gdrive_cap_gb"] * GB)
    room = cap - used
    free = drive_free()
    if free is not None:
        room = min(room, int(free) - int(CFG["drive_safety_gb"] * GB))
    return max(room, 0)


def sync_ledger(keys):
    """以 Drive 現況補記帳本(只認分享內有的 檔名+大小)。
    處理「檔案已傳完、但程式在記帳前就崩潰」,以及你先前手動備份過的檔案。"""
    n = 0
    for path, name, size in drive_files():
        if (name, size) in keys and not known(name, size):
            mark(name, size, "done_existing", path)
            n += 1
    if n:
        log.info(f"對帳: Drive 上有 {n} 個檔案原本不在帳本,已補記")


# ------------------------------------------------------------ PikPak
class PikPak:
    """所有對 PikPak 的呼叫集中在這個類別;API 有變動只需要改這裡。"""

    def __init__(self, client):
        self.c = client
        self.base = f"https://{client.PIKPAK_API_HOST}/drive/v1"

    async def share(self):
        """回傳 (share_id, pass_code_token, [(file_id, 相對路徑, 檔名, 大小)])"""
        c, link = self.c, re.sub(r"[?#].*$", "", CFG["share_link"].strip())
        info = await c.get_share_info(link, CFG["share_pass"] or None)
        if isinstance(info, Exception):
            raise Fatal(f"分享連結格式錯誤: {info}")
        token = info.get("pass_code_token") or ""
        if not info.get("files") and not token:
            raise Fatal("讀不到分享內容(密碼錯誤、分享已取消或地區限制)")
        share_id = re.search(r"/s/([^/?#]+)", link).group(1)
        out = []

        async def walk(parent_id, prefix, page):
            page_token = None
            while True:
                if page is None:
                    params = {"limit": "100", "share_id": share_id, "pass_code_token": token}
                    if parent_id:
                        params["parent_id"] = parent_id
                    if page_token:
                        params["page_token"] = page_token
                    page = await c._request_get(f"{self.base}/share/detail", params)
                for f in page.get("files") or []:
                    if f.get("kind") == "drive#folder":
                        await walk(f["id"], f"{prefix}{f['name']}/", None)
                    else:
                        out.append((f["id"], f"{prefix}{f['name']}", f["name"], int(f.get("size") or 0)))
                page_token = page.get("next_page_token")
                if not page_token:
                    return
                page = None

        await walk(None, "", info)
        return share_id, token, out

    async def ensure_folder(self, name):
        tok = None
        while True:
            r = await self.c.file_list(size=100, parent_id=None, next_page_token=tok,
                                       additional_filters={"kind": {"eq": "drive#folder"}})
            for f in r.get("files") or []:
                if f["name"] == name:
                    return f["id"]
            tok = r.get("next_page_token")
            if not tok:
                break
        r = await self.c.create_folder(name)
        return (r.get("file") or r)["id"]

    async def children(self, parent_id, max_pages=None):
        out, tok, pages = [], None, 0
        while True:
            r = await self.c.file_list(size=100, parent_id=parent_id, next_page_token=tok)
            for f in r.get("files") or []:
                out.append(dict(id=f["id"], name=f["name"], size=int(f.get("size") or 0),
                                orig=(f.get("params") or {}).get("original_file_id")))
            tok = r.get("next_page_token")
            pages += 1
            if not tok or (max_pages and pages >= max_pages):
                return out

    async def restore(self, share_id, token, ids, parent_id):
        return await self.c._request_post(f"{self.base}/share/restore", {
            "share_id": share_id, "pass_code_token": token, "file_ids": ids,
            "specify_parent_id": True, "parent_id": parent_id})

    async def free(self):
        q = (await self.c.get_quota_info())["quota"]
        return int(q["limit"]) - int(q["usage"])

    async def link(self, file_id):
        r = await self.c.get_download_url(file_id)
        return r.get("web_content_link") or r["medias"][0]["link"]["url"]

    async def delete(self, ids):
        """永久刪除(不進回收站);整批失敗就改逐一刪,單一失敗不影響其他"""
        ids = list(dict.fromkeys(ids))
        for i in range(0, len(ids), 100):
            chunk = ids[i:i + 100]
            try:
                await self.c.delete_forever(chunk)
            except Exception:
                for one in chunk:
                    try:
                        await self.c.delete_forever([one])
                    except Exception:
                        pass


async def connect():
    from pikpakapi import PikPakApi
    session = HOME / "session.json"

    async def save(c, **_):
        session.write_text(json.dumps(c.to_dict()), encoding="utf-8")

    c = None
    if session.exists():
        try:
            c = PikPakApi.from_dict(json.loads(session.read_text(encoding="utf-8")))
            c.token_refresh_callback = save
            await c.refresh_access_token()
        except Exception:
            c = None
    if c is None:
        c = PikPakApi(CFG["pikpak_user"], CFG["pikpak_password"], token_refresh_callback=save)
        await c.login()
        await save(c)
    c.httpx_client.timeout = 60.0
    return PikPak(c)


# ------------------------------------------------------------ 主流程
def pending_of(files):
    pats = load_ignore()
    seen, todo, shelved = set(), [], []
    now = time.time()
    for fid, path, name, size in files:
        key = (name, size)
        if key in seen:
            continue
        seen.add(key)
        if known(name, size) or any(fnmatch.fnmatch(name, p) for p in pats):
            continue
        n, ts = fail_info(name, size)
        if n >= CFG["max_fail"] and now - ts < CFG["retry_failed_after_h"] * 3600:
            shelved.append(path)
            continue
        todo.append(Item(fid, path, name, size))
    todo.sort(key=lambda t: fail_info(t.name, t.size)[0])  # 曾失敗的排後面(穩定排序)
    return todo, shelved


def take_batch(todo, free_pp, room):
    """同一批內檔名不可重複(PikPak 暫存資料夾是平面的);總量不得超過兩邊的剩餘空間"""
    batch, rest, total, names = [], [], 0, set()
    for t in todo:
        if (len(batch) < CFG["batch_max_files"] and t.name not in names
                and total + t.size <= free_pp and total + t.size <= room):
            batch.append(t)
            total += t.size
            names.add(t.name)
        else:
            rest.append(t)
    return batch, rest


async def purge(pp, relay, extra=()):
    ids = [k["id"] for k in await pp.children(relay)] + list(extra)
    if ids:
        await pp.delete(ids)
        log.info(f"清除 PikPak 暫存 {len(set(ids))} 檔")


def match_kids(kids, batch, got):
    by_fid = {b.fid: b for b in batch}
    for k in kids:
        if k["orig"] in by_fid and k["orig"] not in got:
            got[k["orig"]] = k
    for k in kids:  # 沒有 original_file_id 時,退而用檔名+大小比對(只限暫存資料夾內)
        if k["orig"]:
            continue
        for b in batch:
            if b.fid not in got and b.name == k["name"] and b.size == k["size"]:
                got[b.fid] = k
                break


async def wait_restored(pp, relay, batch):
    got = {}
    deadline = time.time() + CFG["restore_wait_s"]
    while True:
        match_kids(await pp.children(relay), batch, got)
        if len(got) == len(batch) or time.time() >= deadline:
            break
        await asyncio.sleep(2)
    if not got:
        # 保險:若 parent_id 沒生效,副本會落在根目錄。這裡只認 original_file_id 完全吻合者,絕不碰其他檔案。
        by_fid = {b.fid for b in batch}
        for k in await pp.children(None, max_pages=CFG["root_scan_pages"]):
            if k["orig"] in by_fid and k["orig"] not in got:
                got[k["orig"]] = k
        if got:
            log.warning("轉存副本落在 PikPak 根目錄(parent_id 未生效),仍會逐一處理並刪除")
    return got


def transfer(link, item, kid_size):
    rclone("copyurl", link, dest(item.path), *CFG["rclone_flags"])
    got = json.loads(rclone("lsjson", "--no-mimetype", "--no-modtime", dest(item.path)).stdout or "[]")
    if len(got) != 1 or got[0]["Size"] not in (item.size, kid_size):
        have = got[0]["Size"] if got else "無檔案"
        raise RuntimeError(f"上傳後大小不符(Drive {have},預期 {item.size})")


async def run_pass(pp):
    share_id, token, files = await pp.share()
    sync_ledger({(f[2], f[3]) for f in files})
    relay = await pp.ensure_folder(RELAY_DIR)
    await purge(pp, relay)
    used = drive_used()
    todo, shelved = pending_of(files)
    log.info(f"分享共 {len(files)} 檔;待傳 {len(todo)} 檔 / {sum(t.size for t in todo) / GB:.2f} GB;"
             f"擱置(多次失敗) {len(shelved)} 檔")
    ok, failed_now, streak = 0, set(), []

    while todo:
        free_pp = await pp.free() - int(CFG["pikpak_reserve_gb"] * GB)
        room = drive_room(used)
        batch, rest = take_batch(todo, free_pp, room)
        if not batch:
            smallest = min(t.size for t in todo)
            if smallest > room:
                raise Pause(f"Drive 已滿(尚可寫入 {room / GB:.2f} GB,最小待傳檔 {smallest / GB:.2f} GB),剩 {len(todo)} 檔")
            raise Pause(f"PikPak 剩餘空間 {max(free_pp, 0) / GB:.2f} GB 放不下待傳檔,剩 {len(todo)} 檔")
        todo = rest
        log.info(f"批次 {len(batch)} 檔 / {sum(b.size for b in batch) / GB:.2f} GB "
                 f"(PikPak 可用 {free_pp / GB:.2f} GB,Drive 可寫 {room / GB:.2f} GB)")

        leftovers = set()
        try:
            await pp.restore(share_id, token, [b.fid for b in batch], relay)
            got = await wait_restored(pp, relay, batch)
            if not got:
                raise Fatal("轉存後在暫存資料夾與根目錄都找不到副本,已停止以免殘留累積;"
                            "請到 PikPak 檢查是否有剛轉存的檔案,並回報給我")
            leftovers = {k["id"] for k in got.values()}
            for b in batch:
                kid = got.get(b.fid)
                if kid is None:
                    fail_note(b.name, b.size)
                    failed_now.add(b)
                    streak.append((b.name, b.size))
                    log.warning(f"[MISS] {b.path}: 轉存後沒出現,稍後重試")
                else:
                    try:
                        transfer(await pp.link(kid["id"]), b, kid["size"])
                        mark(b.name, b.size, "done", b.path)
                        used += b.size
                        ok += 1
                        streak = []
                        log.info(f"[OK] ({ok}) {b.path}  {b.size / 1048576:.1f} MB")
                    except Exception as e:
                        fail_note(b.name, b.size)
                        failed_now.add(b)
                        streak.append((b.name, b.size))
                        log.warning(f"[FAIL] {b.path}: {e}")
                    finally:
                        try:
                            await pp.delete([kid["id"]])
                            leftovers.discard(kid["id"])
                        except Exception as e:
                            log.warning(f"刪除 PikPak 副本失敗(下一輪會清): {e}")
                if len(streak) >= 3:
                    fail_undo(streak)  # 連續失敗多半是系統性問題(流量額度、網路),不算在檔案頭上
                    raise Pause("連續 3 個檔案失敗,可能是 PikPak 流量額度用完或網路問題")
        finally:
            await purge(pp, relay, extra=leftovers)

    if shelved:
        log.warning(f"{len(shelved)} 檔因多次失敗暫時擱置(約 {CFG['retry_failed_after_h']} 小時後再試): "
                    + "; ".join(shelved[:5]) + (" ..." if len(shelved) > 5 else ""))
    if failed_now:
        raise Pause(f"本輪有 {len(failed_now)} 檔失敗,稍後重試")


async def cmd_run(once):
    wait = CFG["error_retry_s"]
    while True:
        try:
            pp = await connect()
            await run_pass(pp)
            log.info("[DONE] 全部處理完成")
            return 0
        except Pause as p:
            log.info(f"[PAUSE] {p}")
            if once:
                return 10
            log.info(f"{CFG['pause_sleep_min']} 分鐘後自動重試(Ctrl+C 可結束,進度已記錄)")
            await asyncio.sleep(CFG["pause_sleep_min"] * 60)
            wait = CFG["error_retry_s"]
        except Fatal as e:
            log.error(f"[FATAL] {e}")
            return 2
        except Exception as e:
            log.error(f"[ERROR] {type(e).__name__}: {e}")
            if once:
                return 1
            log.info(f"{wait} 秒後重試")
            await asyncio.sleep(wait)
            wait = min(wait * 2, 1800)


async def cmd_scan(write_list=True):
    pp = await connect()
    _, _, files = await pp.share()
    sync_ledger({(f[2], f[3]) for f in files})
    if not write_list:
        return 0
    todo, shelved = pending_of(files)
    with open(HOME / "pending.csv", "w", encoding="utf-8-sig") as fp:
        fp.write("path,size_GB\n")
        for t in todo:
            fp.write(f'"{t.path}",{t.size / GB:.3f}\n')
    log.info(f"分享共 {len(files)} 檔,待傳 {len(todo)} 檔 / {sum(t.size for t in todo) / GB:.1f} GB -> pending.csv")
    return 0


def cmd_status():
    rows = db().execute("SELECT status, COUNT(*), COALESCE(SUM(size),0) FROM ledger GROUP BY status").fetchall()
    for status, n, size in rows:
        print(f"{status:14s} {n:6d} 檔  {size / GB:8.2f} GB")
    if not rows:
        print("帳本是空的")
    for name, size, n in db().execute("SELECT name, size, n FROM fails WHERE n>0 ORDER BY n DESC LIMIT 20"):
        print(f"失敗 {n} 次: {name} ({size / GB:.2f} GB)")
    return 0


def fix_console():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")  # Windows 主控台編碼不支援時不要崩潰
        except Exception:
            pass


def setup_log():
    from logging.handlers import RotatingFileHandler
    fmt = logging.Formatter("%(asctime)s %(message)s", "%m-%d %H:%M:%S")
    for h in (logging.StreamHandler(),
              RotatingFileHandler(HOME / "relay.log", maxBytes=5_000_000, backupCount=3, encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)
    log.setLevel(logging.INFO)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    cmd = argv[0] if argv else ""
    if cmd not in ("run", "scan", "status", "seed"):
        print(__doc__)
        return 1
    fix_console()
    if cmd == "status":
        return cmd_status()
    if not shutil.which("rclone"):
        print("找不到 rclone,請先安裝並加入 PATH", file=sys.stderr)
        return 2
    if not acquire_lock():  # 排程器重複啟動時安靜結束,不寫 log
        print("已有另一個 relay.py 在執行,本次結束", file=sys.stderr)
        return 3
    setup_log()
    try:
        if cmd == "seed":
            return asyncio.run(cmd_scan(write_list=False))
        if cmd == "scan":
            return asyncio.run(cmd_scan())
        return asyncio.run(cmd_run("--once" in argv))
    except KeyboardInterrupt:
        log.info("已中斷;進度已記錄,下次執行會從中斷處接續")
        return 130


if __name__ == "__main__":
    sys.exit(main())
