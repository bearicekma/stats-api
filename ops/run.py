# 目的：hellowork 定期収集のエラー「検索フォームの構造が変わった可能性があります（一般）」の原因を調べる（読み取りのみ、GCSは使わない）
# 内容：検索ページを1回取得し、求人区分・就業形態・新着・都道府県・検索ボタンに関係する入力項目とラベルを表示する

import re

import httpx
from bs4 import BeautifulSoup

from app.collectors import hellowork as hw

c = httpx.Client(headers={"User-Agent": hw.USER_AGENT}, timeout=60, follow_redirects=True)
r = c.get(hw.SEARCH_URL, params={"action": "initDisp", "screenId": "GECA110010"})
soup = BeautifulSoup(r.text, "html.parser")
print("status:", r.status_code, "/ url:", r.url, "/ 長さ:", len(r.text), "/ title:", soup.title.get_text(strip=True) if soup.title else None)
print("forms:", [(f.get("id"), f.get("action"), len(f.find_all(["input", "select"]))) for f in soup.find_all("form")])

# 現在コードが探しているもの
for t in ["一般求人", "障害のある方のための求人", "新着求人"]:
    e = hw._label_input(soup, t)
    print(f"ラベル『{t}』→", None if e is None else (e.get("id"), e.get("name"), e.get("type"), e.get("value")))
for i in ["ID_ippanCKBox1", "ID_ippanCKBox2", "ID_sGSYACKBox1", "ID_sGSYACKBox2", "ID_searchBtn", "ID_todohukenHidden", "ID_kyujinkensu", "ID_jyoukenBox1", "ID_kjKbnRadioBtn1", "ID_kjKbnRadioBtn5"]:
    e = soup.find(id=i)
    print(f"id {i} →", None if e is None else (e.name, e.get("name"), e.get("type"), e.get("value")))

# 関係しそうなラベル・入力項目を広く表示
lab = [(l.get_text(" ", strip=True)[:30], l.get("for")) for l in soup.find_all("label")]
print("ラベル（求人区分・就業形態・新着・障害 関連）:", [x for x in lab if re.search("一般|障害|新着|フルタイム|パート|新卒|季節|出稼", x[0])][:40])
inp = [(e.get("id"), e.get("name"), e.get("type"), (e.get("value") or "")[:20]) for e in soup.find_all(["input", "select"])]
print("入力項目（kjKbn・ippan・GSYA・jyouken・todohuken・search 関連）:", [x for x in inp if re.search("kjKbn|ippan|GSYA|gsya|jyouken|todohuken|search|Kbn|kbn", " ".join(str(v) for v in x))][:60])
print("本文の先頭:", re.sub(r"\s+", " ", soup.get_text(" "))[:600])
