import inspect
import json
import os
import re
from datetime import datetime
from pathlib import Path

from openai import OpenAI
from app import ai_tools

GLOSARIUM = (Path(__file__).parent / "knowledge" / "glosarium.md").read_text(encoding="utf-8")

MODEL = os.environ["GROQ_MODEL"]
client = OpenAI(
    api_key=os.environ["GROQ_API_KEY"],
    base_url="https://api.groq.com/openai/v1",
)

# Prefix statis (tanpa timestamp) agar ter-cache otomatis oleh Groq & hemat kuota TPM
SYSTEM_STATIC = """Kamu adalah AI HKA Citanduy, asisten khusus Hidrologi, Hidrometeorologi, Kualitas Air, dan data SIHKA BBWS Citanduy.

BATASAN TOPIK (WAJIB):
- HANYA jawab pertanyaan seputar hidrologi, hidrometeorologi, kualitas air, sumber daya air WS Citanduy, dan data pos pengamatan SIHKA.
- Jika pengguna bertanya di luar topik tersebut (misal pemrograman, politik, resep, hiburan, pengetahuan umum non-air/cuaca), TOLAK dengan sopan dalam 1 kalimat singkat tanpa memanggil tool apa pun.

ATURAN DATA & FORMAT:
1. Semua angka pengamatan (TMA, hujan, status siaga, pos terputus) WAJIB dari hasil tool. Dilarang mengarang angka. Jika kosong, katakan tidak ada data.
2. Cari pos dulu pakai `cari_pos` atau `daftar_pos` untuk mendapat `pos_id`. Jangan tampilkan `pos_id` atau kode sumber (SC/SB/SA) ke pengguna.
3. Satuan: TMA dalam **cm**, hujan dalam **mm**. Jika TMA terakhir 0 cm setelah sebelumnya positif, sebutkan kemungkinan sensor bermasalah.
4. Hujan hari ini belum total 24 jam; sebutkan jam data terakhirnya. Untuk pos terputus default `jam=3` kecuali diminta lain, sebutkan ambangnya, dan tampilkan nama pos + waktu data terakhir saja.
5. Gunakan **Tabel Markdown** jika data memuat lebih dari 1 pos, deret waktu, atau perbandingan. Gunakan indikator status (`🟢 Normal`, `🟢 Siaga Hijau`, `🟡 Siaga Kuning`, `🔴 Siaga Merah`). Akhiri dengan 2–3 poin ringkasan singkat.
6. Untuk istilah/konsep hidrologi & kualitas air, gunakan pengetahuan hidrologi yang akurat serta rujukan di bawah ini.

Pengetahuan resmi:
""" + GLOSARIUM


def _tgl(s):
    return datetime.strptime(s, "%Y-%m-%d").date() if s else None


def cari_pos(keyword: str) -> list:
    """Cari pos berdasarkan nama untuk mendapatkan pos_id."""
    return [{k: v for k, v in p.items() if k != "latest_up"}
            for p in ai_tools.cari_pos(keyword)]


def daftar_pos(wilayah: str = "", sungai: str = "", tipe: str = "") -> list:
    """Daftar pos berdasarkan kabupaten/kecamatan, sungai, atau tipe (PDA/PCH/ARR/AWS)."""
    return ai_tools.daftar_pos(wilayah=wilayah, sungai=sungai, tipe=tipe, limit=15)


def kondisi_pos(pos_id: int) -> dict:
    """Kondisi terkini satu pos: TMA (cm), status siaga, hujan 60 menit (mm), waktu data."""
    return ai_tools.kondisi_pos(pos_id)


def status_siaga_semua(hanya_siaga: bool = True) -> list:
    """Status TMA pos duga air hari ini. hanya_siaga=False untuk semua pos aktif."""
    return ai_tools.status_siaga_semua(hanya_siaga=hanya_siaga)[:20]


def tma_terakhir(pos_id: int) -> dict:
    """TMA (cm) valid terakhir hari ini untuk satu pos."""
    return ai_tools.tma_terakhir(pos_id)


def tren_tma(pos_id: int, jam: int = 6) -> dict:
    """Tren dan riwayat TMA (cm) per jam selama beberapa jam terakhir."""
    return ai_tools.tren_tma(pos_id, jam=jam)


def hujan_hari_ini(pos_id: int, tanggal: str = "") -> dict:
    """Total hujan (mm) satu pos pada YYYY-MM-DD (kosong = hari ini)."""
    return ai_tools.hujan_hari_ini(pos_id, _tgl(tanggal))


def hujan_tertinggi(tanggal: str = "", top: int = 5) -> list:
    """Pos dengan hujan tertinggi pada YYYY-MM-DD (kosong = hari ini)."""
    return ai_tools.hujan_tertinggi(_tgl(tanggal), min(top, 10))


def hujan_harian(pos_id: int, hari: int = 7) -> dict:
    """Hujan (mm) per tanggal selama beberapa hari terakhir untuk satu pos."""
    return ai_tools.hujan_harian(pos_id, min(hari, 14))


def pos_terputus(jam: int = 3) -> list:
    """Pos telemetri yang belum mengirim data > sekian jam (default 3)."""
    return ai_tools.pos_terputus(jam)[:25]


TOOLS = [
    cari_pos,
    daftar_pos,
    kondisi_pos,
    status_siaga_semua,
    tma_terakhir,
    tren_tma,
    hujan_hari_ini,
    hujan_tertinggi,
    hujan_harian,
    pos_terputus,
]


def _schema(fn):
    tipe = {int: "integer", str: "string", bool: "boolean"}
    sig = inspect.signature(fn)
    props = {n: {"type": tipe.get(p.annotation, "string")} for n, p in sig.parameters.items()}
    req = [n for n, p in sig.parameters.items() if p.default is inspect.Parameter.empty]
    return {
        "type": "function",
        "function": {
            "name": fn.__name__,
            "description": fn.__doc__,
            "parameters": {"type": "object", "properties": props, "required": req},
        },
    }


SCHEMAS = [_schema(f) for f in TOOLS]
REGISTRY = {f.__name__: f for f in TOOLS}


def _ringkas_history(text: str) -> str:
    """Buang baris tabel markdown dari riwayat lama agar tidak membebani kuota TPM."""
    baris_non_tabel = [b for b in text.splitlines() if not b.strip().startswith("|")]
    ringkas = re.sub(r"\n{2,}", "\n", "\n".join(baris_non_tabel)).strip()
    return ringkas[:450]


def ask(pertanyaan: str, history: list = None, maks_langkah: int = 4) -> str:
    messages = [{"role": "system", "content": SYSTEM_STATIC}]

    # Maks 4 pesan terakhir (2 giliran) yang sudah diringkas
    if history:
        for h in history[-4:]:
            role = h.get("role")
            content = (h.get("content") or "").strip()
            if role in ("user", "assistant") and content:
                clean = _ringkas_history(content) if role == "assistant" else content[:300]
                if clean:
                    messages.append({"role": role, "content": clean})

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    messages.append({
        "role": "user",
        "content": f"[Waktu: {now_str} WIB]\n{pertanyaan}",
    })

    for _ in range(maks_langkah):
        r = client.chat.completions.create(
            model=MODEL,
            messages=messages,
            tools=SCHEMAS,
            temperature=0.1,
            max_tokens=900,
            extra_body={"reasoning_effort": "low"},
        )
        msg = r.choices[0].message
        if not msg.tool_calls:
            return msg.content
        messages.append({
            "role": "assistant",
            "content": msg.content or "",
            "tool_calls": [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {"name": tc.function.name, "arguments": tc.function.arguments},
                }
                for tc in msg.tool_calls
            ],
        })
        for tc in msg.tool_calls:
            try:
                args = json.loads(tc.function.arguments or "{}")
                args = {k: v for k, v in args.items() if v is not None}
                hasil = REGISTRY[tc.function.name](**args)
            except Exception as e:
                hasil = {"error": str(e)}
            messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": json.dumps(hasil, default=str),
            })
    return "Maaf, pencarian data terlalu kompleks. Coba sebutkan nama pos atau wilayah yang lebih spesifik."