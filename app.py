import streamlit as st
import pandas as pd
from io import BytesIO
from datetime import datetime, timedelta

def extract_pelabuhan_name(df):
    skip_words = {"CABANG", "PELABUHAN", "NAN", ""}
    for idx in [1, 2]:
        if idx < len(df):
            val = str(df.iloc[idx, 1]).strip().upper()
            if val not in skip_words:
                return val
    return "UNKNOWN"

def extract_total_nominal_from_tiket_terjual(file):
    try:
        xls = pd.ExcelFile(file)
        df = xls.parse(xls.sheet_names[0])
    except Exception as e:
        st.error(f"Error membaca file Excel: {e}")
        return None, 0

    pelabuhan = extract_pelabuhan_name(df)

    mask = df.iloc[:, 0].astype(str).str.upper().str.strip().str.contains("TOTAL JUMLAH")
    total_row = df[mask]

    if total_row.empty:
        total_nominal = 0
    else:
        row_values = total_row.iloc[0].dropna()
        numerics = row_values[row_values.apply(lambda x: isinstance(x, (int, float)))]
        total_nominal = numerics.max() if not numerics.empty else 0

    return pelabuhan, total_nominal

def extract_tarif_summary_per_pelabuhan(df, tanggal):
    df['CETAK BOARDING PASS'] = pd.to_datetime(df['CETAK BOARDING PASS'], errors='coerce', dayfirst=True)
    start = pd.Timestamp(f"{tanggal} 00:00:00")
    end = pd.Timestamp(f"{tanggal} 08:00:00")
    filtered = df[(df['CETAK BOARDING PASS'] >= start) & (df['CETAK BOARDING PASS'] < end)]
    return filtered.groupby('ASAL')['TARIF'].sum().to_dict()

def extract_naik_turun(df_summary_raw, df_invoice_raw, start_date, end_date):
    df_summary = df_summary_raw.copy()
    df_invoice = df_invoice_raw.copy()

    df_summary['PEMESANAN'] = pd.to_datetime(df_summary['PEMESANAN'], dayfirst=True, errors='coerce')
    df_invoice['TANGGAL INVOICE'] = pd.to_datetime(df_invoice['TANGGAL INVOICE'], errors='coerce')

    end_date = pd.to_datetime(end_date) + timedelta(days=1) - timedelta(seconds=1)

    fs = df_summary[(df_summary['PEMESANAN'] >= start_date) & (df_summary['PEMESANAN'] <= end_date)].copy()
    fs = fs[['NOMOR INVOICE', 'TARIF', 'ASAL']].dropna()
    fs = fs.rename(columns={'NOMOR INVOICE': 'NOMER INVOICE', 'ASAL': 'KEBERANGKATAN'})
    fs['HARGA'] = -fs['TARIF'].astype(float)
    tambahan = fs[['NOMER INVOICE', 'HARGA', 'KEBERANGKATAN']]

    invoice_filtered = df_invoice[(df_invoice['TANGGAL INVOICE'] >= start_date) & (df_invoice['TANGGAL INVOICE'] <= end_date)].copy()

    combined = pd.concat([invoice_filtered, tambahan], ignore_index=True)
    return combined.groupby('KEBERANGKATAN')['HARGA'].sum().to_dict()

def build_output_table(tiket_data, penambahan_data, pengurangan_data, naik_turun_data):
    pelabuhan_list = ["MERAK", "BAKAUHENI", "KETAPANG", "GILIMANUK", "CIWANDAN", "PANJANG", "WIKA BETON"]
    data = []
    for p in pelabuhan_list:
        tiket = tiket_data.get(p, 0)
        tambah = penambahan_data.get(p, 0)
        kurang = pengurangan_data.get(p, 0)
        naik_turun = naik_turun_data.get(p, 0)
        pinbuk = tiket + tambah - kurang + naik_turun
        data.append({
            "Pelabuhan asal": p.title(),
            "Nominal tiket terjual": tiket,
            "Nominal penambahan": tambah,
            "Nominal pengurangan": kurang,
            "Nominal naik turun golongan": naik_turun,
            "Nominal Pinbuk": pinbuk
        })
    df_out = pd.DataFrame(data)
    df_out.loc[len(df_out.index)] = {
        "Pelabuhan asal": "Total",
        "Nominal tiket terjual": df_out["Nominal tiket terjual"].sum(),
        "Nominal penambahan": df_out["Nominal penambahan"].sum(),
        "Nominal pengurangan": df_out["Nominal pengurangan"].sum(),
        "Nominal naik turun golongan": df_out["Nominal naik turun golongan"].sum(),
        "Nominal Pinbuk": df_out["Nominal Pinbuk"].sum()
    }
    return df_out

def convert_df_to_excel(df):
    output = BytesIO()
    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
        df.to_excel(writer, index=False, sheet_name='Rekonsiliasi')
    return output.getvalue()

def format_ribuan(val):
    if pd.isna(val):
        return ""
    return f"{val:,.0f}"

st.set_page_config(page_title="Rekonsiliasi Saleschannel", layout="wide")
st.title("🚢 Rekonsiliasi Saleschannel")

with st.sidebar:
    st.header("📂 Input Data Files")
    with st.expander("Unggah File Excel (Tiket Terjual, Tiket Summary, Invoice)"):
        files_tiket = st.file_uploader("Upload dokumen Tiket Terjual (xlsx)", type=["xlsx"], accept_multiple_files=True)
        file_summary = st.file_uploader("Upload dokumen Tiket Summary (xlsx)", type=["xlsx"])
        file_invoice = st.file_uploader("Upload dokumen Invoice (xlsx)", type=["xlsx"])
    st.header("📅 Pilih Tanggal")
    tanggal_penambahan = st.date_input("Tanggal Penambahan (jam 00:00-08:00)", help="Pilih tanggal untuk nominal penambahan (jam 00:00 - sebelum 08:00)")
    tanggal_pengurangan = st.date_input("Tanggal Pengurangan (jam 00:00-08:00)", help="Pilih tanggal untuk nominal pengurangan (jam 00:00 - sebelum 08:00)")
    tanggal_naikturun = st.date_input("Rentang Tanggal Naik Turun Golongan", value=(datetime(2025,5,14), datetime(2025,5,18)), help="Pilih rentang tanggal untuk nominal naik turun golongan")

if files_tiket and file_summary and file_invoice:
    with st.spinner("Memproses data..."):
        tiket_data = {}
        for file in files_tiket:
            pelabuhan, total = extract_total_nominal_from_tiket_terjual(file)
            if pelabuhan:
                tiket_data[pelabuhan.upper()] = tiket_data.get(pelabuhan.upper(), 0) + total

        df_summary = pd.read_excel(file_summary)
        df_invoice = pd.read_excel(file_invoice)

        penambahan_data = extract_tarif_summary_per_pelabuhan(df_summary, tanggal_penambahan)
        pengurangan_data = extract_tarif_summary_per_pelabuhan(df_summary, tanggal_pengurangan)
        naik_turun_data = extract_naik_turun(df_summary, df_invoice, pd.Timestamp(tanggal_naikturun[0]), pd.Timestamp(tanggal_naikturun[1]))

        df_output = build_output_table(tiket_data, penambahan_data, pengurangan_data, naik_turun_data)

        st.subheader("📊 Hasil Rekonsiliasi Saleschannel")
        # Format tabel output dengan ribuan separator dan highlight baris Total
        styled_df = df_output.style.format({
            "Nominal tiket terjual": format_ribuan,
            "Nominal penambahan": format_ribuan,
            "Nominal pengurangan": format_ribuan,
            "Nominal naik turun golongan": format_ribuan,
            "Nominal Pinbuk": format_ribuan,
        }).apply(lambda x: ['font-weight: bold; background-color: #d0f0c0' if x['Pelabuhan asal'] == 'Total' else '' for i in x], axis=1)
        st.dataframe(styled_df, height=400)

        excel_data = convert_df_to_excel(df_output)
        st.download_button(
            label="📥 Download Hasil Rekonsiliasi (.xlsx)",
            data=excel_data,
            file_name="rekonsiliasi_saleschannel.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )
else:
    st.warning("⚠️ Silakan upload ketiga dokumen Excel dan pilih semua tanggal terlebih dahulu.")
