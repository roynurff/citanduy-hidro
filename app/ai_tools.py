from datetime import datetime, timedelta
from app.models import Pos

import os
from playhouse.db_url import connect

db = connect(os.environ["AGENT_DATABASE_URL"])

def cari_pos(keyword: str, limit: int = 5):
    """Cari pos berdasarkan nama (tidak peka huruf besar/kecil)."""
    cur = db.execute_sql(
        "SELECT id, nama, tipe, sungai, kecamatan, kabupaten, latest_up "
        "FROM pos WHERE nama ILIKE %s ORDER BY nama LIMIT %s",
        (f"%{keyword}%", limit),
    )
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _pembacaan_terakhir_per_pos(hari: int = 7):
    """{pos_id: waktu pembacaan terakhir} dari rdaily, `hari` hari ke belakang."""
    cur = db.execute_sql(
        "SELECT pos_id, raw FROM rdaily "
        "WHERE pos_id IS NOT NULL AND sampling BETWEEN CURRENT_DATE - %s AND CURRENT_DATE",
        (hari,),
    )
    last = {}
    for pos_id, raw in cur.fetchall():
        data = parse_raw(raw)
        if data and (pos_id not in last or data[-1]["t"] > last[pos_id]):
            last[pos_id] = data[-1]["t"]
    return last


def pos_terputus(jam: int = 3):
    """Pos telemetri (punya data 7 hari terakhir) yang belum kirim data > `jam` jam."""
    last = _pembacaan_terakhir_per_pos()
    batas = datetime.now() - timedelta(hours=jam)
    cur = db.execute_sql(
        "SELECT id, nama, tipe FROM pos WHERE id = ANY(%s) ORDER BY nama",
        (list(last),),
    )
    hasil = []
    for id_, nama, tipe in cur.fetchall():
        if last[id_] < batas:
            hasil.append({"id": id_, "nama": nama, "tipe": tipe,
                          "data_terakhir": last[id_].isoformat()})
    return hasil


import json


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_raw(raw, source=None):
    """raw JSON rdaily -> list pembacaan terurut waktu."""
    try:
        items = json.loads(raw)
    except (TypeError, ValueError):
        return []
    skala = 100 if source in ("SC", "SB") else 1   # SC/SB masih kirim TMA dalam meter
    out = []
    for it in items:
        try:
            t = datetime.fromisoformat(it["sampling"])
        except (KeyError, ValueError, TypeError):
            continue
        w = _f(it.get("wlevel"))
        out.append({"t": t, "rain": _f(it.get("rain")),
                    "wlevel": w * skala if w is not None else None})
    out.sort(key=lambda x: x["t"])
    return out


def tma_terakhir(pos_id: int):
    """TMA valid terakhir hari ini. wlevel <= 0 dianggap sensor mati."""
    cur = db.execute_sql(
        "SELECT source, raw FROM rdaily WHERE pos_id = %s AND sampling = CURRENT_DATE",
        (pos_id,),
    )
    data = []
    for src, raw in cur.fetchall():
        data += parse_raw(raw, src)
    data.sort(key=lambda x: x["t"])
    valid = [d for d in data if d["wlevel"] is not None and d["wlevel"] > 0]
    terakhir = data[-1] if data else None
    return {
        "pos_id": pos_id,
        "satuan": "cm",
        "data_masuk_terakhir": terakhir["t"].isoformat() if terakhir else None,
        "wlevel_pembacaan_terakhir": terakhir["wlevel"] if terakhir else None,
        "tma_valid_terakhir": valid[-1]["wlevel"] if valid else None,
        "waktu_tma_valid": valid[-1]["t"].isoformat() if valid else None,
    }


RAIN_MAX = 1000  # mm; batas wajar, buang nilai sampah


def _hujan_dari_raw(raw, source, mulai=None, sampai=None):
    vals = [
        d["rain"] for d in parse_raw(raw)
        if (mulai is None or d["t"] >= mulai)
        and (sampai is None or d["t"] <= sampai)
        and d["rain"] is not None and 0 <= d["rain"] < RAIN_MAX
    ]
    if not vals:
        return 0.0
    if source in ("SA", "SB"):          # per interval
        return sum(vals)
    # kumulatif (reset ~07:00): jumlahkan kenaikan positif saja
    return sum(b - a for a, b in zip(vals, vals[1:]) if b > a)


def _siaga(wlevel, sh, sk, sm):
    if sm and wlevel >= sm:
        return "Siaga Merah"
    if sk and wlevel >= sk:
        return "Siaga Kuning"
    if sh and wlevel >= sh:
        return "Siaga Hijau"
    return "Normal"


def kondisi_pos(pos_id: int, sekarang=None):
    """Kondisi terkini satu pos: TMA + status siaga, hujan 60 menit terakhir, waktu data.
    `sekarang` hanya untuk pengujian dengan data lama."""
    sekarang = sekarang or datetime.now()
    row = db.execute_sql(
        "SELECT nama, tipe, sh, sk, sm FROM pos WHERE id = %s", (pos_id,)).fetchone()
    if not row:
        return {"error": "pos tidak ditemukan"}
    nama, tipe, sh, sk, sm = row
    rows = db.execute_sql(
        "SELECT source, raw FROM rdaily WHERE pos_id = %s AND sampling = %s",
        (pos_id, sekarang.date())).fetchall()
    if valid and str(tipe) == "2":
        w = valid[-1]["wlevel"]
        hasil.update(tma_cm=w, waktu_tma=valid[-1]["t"].isoformat(),
                     status_tma=_siaga(w, sh, sk, sm) if any((sh, sk, sm)) else "ambang siaga belum diatur",
                     ambang_cm={"hijau": sh, "kuning": sk, "merah": sm})
    data = []
    for src, raw in rows:
        data += parse_raw(raw, src)
    data = sorted((d for d in data if d["t"] <= sekarang), key=lambda x: x["t"])
    valid = [d for d in data if d["wlevel"] is not None and d["wlevel"] > 0]

    hasil = {"pos_id": pos_id, "nama": nama,
             "data_masuk_terakhir": data[-1]["t"].isoformat() if data else None}
    if valid:
        w = valid[-1]["wlevel"]
        hasil.update(tma_cm=w, waktu_tma=valid[-1]["t"].isoformat(),
                     status_tma=_siaga(w, sh, sk, sm) if any((sh, sk, sm)) else "ambang siaga belum diatur",
                     ambang_cm={"hijau": sh, "kuning": sk, "merah": sm})
    if any(d["rain"] is not None for d in data):
        mulai = sekarang - timedelta(minutes=60)
        hujan = max(_hujan_dari_raw(raw, src, mulai, sekarang) for src, raw in rows)
        hasil["hujan_60_menit_mm"] = round(hujan, 1)
        hasil["siaga_hujan"] = hujan > 5.0
    return hasil


def hujan_hari_ini(pos_id: int, tanggal=None):
    """Total hujan (mm) pada tanggal rdaily (default hari ini, 00:00 sampai sekarang)."""
    cur = db.execute_sql(
        "SELECT source, raw FROM rdaily "
        "WHERE pos_id = %s AND sampling = COALESCE(%s, CURRENT_DATE)",
        (pos_id, tanggal),
    )
    # max, bukan sum: satu pos satu penakar, jangan dobel kalau ada 2 baris/vendor
    total = max((_hujan_dari_raw(raw, src) for src, raw in cur.fetchall()), default=0.0)
    return {"pos_id": pos_id, "hujan_mm": round(total, 1)}


def hujan_tertinggi(tanggal=None, top: int = 5):
    """Pos dengan hujan tertinggi pada tanggal (default hari ini)."""
    cur = db.execute_sql(
        "SELECT r.pos_id, p.nama, p.tipe, r.source, r.raw FROM rdaily r "
        "JOIN pos p ON p.id = r.pos_id "
        "WHERE r.sampling = COALESCE(%s, CURRENT_DATE) AND p.tipe != '2'",
        (tanggal,),
    )
    per = {}
    for pos_id, nama, tipe, src, raw in cur.fetchall():
        h = round(_hujan_dari_raw(raw, src), 1)
        if pos_id not in per or h > per[pos_id]["hujan_mm"]:
            per[pos_id] = {"pos_id": pos_id, "nama": nama, "tipe": tipe, "hujan_mm": h}
    urut = sorted((v for v in per.values() if v["hujan_mm"] > 0),
                  key=lambda v: -v["hujan_mm"])
    return urut[:top]


def hujan_harian(pos_id: int, hari: int = 7):
    """Hujan (mm) per tanggal, `hari` hari terakhir + hari ini.
    Tanggal tanpa data sengaja tidak muncul (beda dengan 0 mm)."""
    cur = db.execute_sql(
        "SELECT sampling, source, raw FROM rdaily "
        "WHERE pos_id = %s AND sampling BETWEEN CURRENT_DATE - %s AND CURRENT_DATE "
        "ORDER BY sampling",
        (pos_id, hari),
    )
    per = {}
    for tgl, src, raw in cur.fetchall():
        per[tgl] = max(per.get(tgl, 0.0), _hujan_dari_raw(raw, src))
    return {t.isoformat(): round(v, 1) for t, v in per.items()}


def status_siaga_semua(hanya_siaga: bool = True):
    """Status TMA terkini seluruh pos duga air hari ini.
    Set hanya_siaga=False jika pengguna meminta daftar/tabel semua pos TMA."""
    cur = db.execute_sql(
        "SELECT p.id, p.nama, p.sungai, p.kabupaten, p.sh, p.sk, p.sm, r.source, r.raw "
        "FROM pos p JOIN rdaily r ON p.id = r.pos_id "
        "WHERE r.sampling = CURRENT_DATE AND p.tipe = '2'"
    )
    per_pos = {}
    for pos_id, nama, sungai, kab, sh, sk, sm, src, raw in cur.fetchall():
        entry = per_pos.setdefault(pos_id, {
            "nama": nama, "sungai": sungai or "-", "kabupaten": kab or "-",
            "sh": sh, "sk": sk, "sm": sm, "data": []
        })
        entry["data"] += parse_raw(raw, src)

    prioritas = {"Siaga Merah": 0, "Siaga Kuning": 1, "Siaga Hijau": 2, "Normal": 3}
    hasil = []
    for info in per_pos.values():
        valid = sorted(
            (d for d in info["data"] if d["wlevel"] is not None and d["wlevel"] > 0),
            key=lambda x: x["t"]
        )
        if not valid:
            continue
        w = valid[-1]["wlevel"]
        sh, sk, sm = info["sh"], info["sk"], info["sm"]
        status = _siaga(w, sh, sk, sm) if any((sh, sk, sm)) else "Normal"
        if hanya_siaga and status == "Normal":
            continue
        hasil.append({
            "nama": info["nama"],
            "sungai": info["sungai"],
            "kabupaten": info["kabupaten"],
            "tma_cm": round(w, 1),
            "status": status,
            "ambang_cm": {"hijau": sh, "kuning": sk, "merah": sm},
            "waktu_data": valid[-1]["t"].strftime("%H:%M"),
        })

    hasil.sort(key=lambda x: (prioritas.get(x["status"], 9), -x["tma_cm"]))
    return hasil


def daftar_pos(wilayah: str = "", sungai: str = "", tipe: str = "", limit: int = 25):
    """Cari daftar pos berdasarkan kabupaten/kecamatan, nama sungai, atau tipe pos (PDA/PCH/ARR/AWS)."""
    conds, params = [], []
    if wilayah:
        conds.append("(kabupaten ILIKE %s OR kecamatan ILIKE %s)")
        params.extend([f"%{wilayah}%", f"%{wilayah}%"])
    if sungai:
        conds.append("sungai ILIKE %s")
        params.append(f"%{sungai}%")
    if tipe:
        map_tipe = {"PCH": "1", "ARR": "1", "PDA": "2", "AWR": "2", "PK": "3", "AWS": "3"}
        kode_tipe = map_tipe.get(tipe.upper().strip(), tipe.strip())
        conds.append("tipe::text = %s")
        params.append(kode_tipe)

    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    params.append(limit)
    cur = db.execute_sql(
        f"SELECT id, nama, tipe, sungai, kecamatan, kabupaten FROM pos {where} ORDER BY nama LIMIT %s",
        tuple(params),
    )
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def tren_tma(pos_id: int, jam: int = 6):
    """Riwayat TMA (cm) per jam selama `jam` jam terakhir untuk melihat tren naik/surut."""
    sekarang = datetime.now()
    mulai = sekarang - timedelta(hours=jam)
    cur = db.execute_sql(
        "SELECT source, raw FROM rdaily "
        "WHERE pos_id = %s AND sampling BETWEEN %s AND %s",
        (pos_id, mulai.date(), sekarang.date()),
    )
    data = []
    for src, raw in cur.fetchall():
        data += parse_raw(raw, src)

    valid = sorted(
        (d for d in data if mulai <= d["t"] <= sekarang and d["wlevel"] is not None and d["wlevel"] > 0),
        key=lambda x: x["t"],
    )
    if not valid:
        return {"pos_id": pos_id, "riwayat_per_jam": [], "tren": "Tidak ada data TMA valid"}

    # Ambil pembacaan terakhir tiap jam agar tabel ringkas dan mudah dibaca
    per_jam = {}
    for d in valid:
        key = d["t"].strftime("%Y-%m-%d %H:00")
        per_jam[key] = {"waktu": d["t"].strftime("%d/%m %H:%M"), "tma_cm": round(d["wlevel"], 1)}

    seri = list(per_jam.values())
    selisih = round(seri[-1]["tma_cm"] - seri[0]["tma_cm"], 1)
    tren = "Naik" if selisih > 2 else ("Surut" if selisih < -2 else "Stabil")
    return {
        "pos_id": pos_id,
        "periode_jam": jam,
        "selisih_cm": selisih,
        "tren": tren,
        "riwayat_per_jam": seri,
    }