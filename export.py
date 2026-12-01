import os
import pandas as pd
from datetime import datetime
import pytz
import math
from decimal import Decimal, ROUND_HALF_UP

from logger_setup import get_logger

logger = get_logger(__name__)


def _warn_unmatched_butikskoder(context, unmatched_counts):
    """Logs one summary warning for rows skipped due to an unmapped butikskod,
    instead of logging per-row (which would flood the log on a large file)."""
    if unmatched_counts:
        logger.warning(
            f"{context}: no output file mapped for butikskod(s) {unmatched_counts} - rows skipped."
        )


def clean_code(value):
    """Return an account/customer code as a clean string.

    pandas reads a numeric column containing any empty cell as float, so
    1580 becomes 1580.0 and an empty cell becomes NaN ("nan" when printed).
    This turns NaN/None into "" and drops a trailing ".0".
    """
    if value is None:
        return ""
    if isinstance(value, float):
        if math.isnan(value):
            return ""
        if value.is_integer():
            return str(int(value))
    text = str(value).strip()
    if text.lower() == "nan":
        return ""
    if text.endswith(".0"):
        text = text[:-2]
    return text


def export_action(file_paths):
    # Match file names to specific data objects. Caller (main.py) is
    # responsible for waiting until the source files have finished being
    # written before calling this - see wait_for_file_stable.
    forsäljning_data = None
    betalsätt_data = None
    följesedlar_data = None
    presentkort_data = None
    presentkort_sålda_data = None

    for file_path in file_paths:
        file_name = os.path.basename(file_path)

        if "Försäljning" in file_name:
            forsäljning_data = pd.read_csv(
                file_path,
                sep=";",
                dtype={"Referens": str, "Netto": str, "Varugrupp": str, "ButikskodWinbag": str},
                encoding="ISO-8859-1",
            )

        elif "Betalsätt" in file_name:
            betalsätt_data = pd.read_csv(
                file_path,
                sep=";",
                encoding="ISO-8859-1",
                dtype={"Belopp": str, "ButikskodWinbag": str, "Bokföringssuffix": str}  # 👈 this preserves "1.490" as string
            )

        elif "Följesedlar" in file_name:
            följesedlar_data = pd.read_csv(
                file_path,
                sep=";",
                dtype={"Netto": str, "Referens": str, "ButikskodWinbag": str,
                       "Kundkod": str, "Bokföringssuffix": str},
                encoding="ISO-8859-1",
            )


        elif "Moms" in file_name:
            moms_data = pd.read_csv(
                file_path, sep=";", dtype={
                "Totalbelopp": str,
                "Basbelopp": str,
                "Moms": str,
                "Moms_2": str,
                "ButikskodMomsWinbag": str
            }, encoding="ISO-8859-1"
            )


        elif "Presentkort_used" in file_name:
            presentkort_data = pd.read_csv(
                file_path, sep=";", dtype={"Belopp": str, "ButikskodWinbag": str, "Presentkortskonto": str}, encoding="ISO-8859-1"
            )

        elif "Presentkort_sold" in file_name:
            presentkort_sålda_data = pd.read_csv(
                file_path,
                sep=";",
                dtype={"Belopp": str, "Kort": str, "ButikskodWinbag": str},
                encoding="ISO-8859-1",
            )

    if forsäljning_data is None or betalsätt_data is None or moms_data is None:
        raise ValueError("One or more required files are missing from the file paths.")

    # Only raise a warning if `presentkort_sålda_data` is missing
    if presentkort_sålda_data is None:
        logger.warning("'Presentkort_sold.csv' is missing. Proceeding without it.")

    if presentkort_data is None:
        logger.warning("'Presentkort_used.csv' is missing. Proceeding without it.")

    if följesedlar_data is None:
        logger.warning("'Följesedlar.csv' is missing. Proceeding without it.")

    file_path = file_paths[0]
    # base_dir = os.path.dirname(file_path)
    export_folder = os.path.join("C:/winbag_export")


    file_map = create_resulting_files(forsäljning_data, export_folder)


    data_00(file_map)
    data_01_02(följesedlar_data, file_map)
    data_03(forsäljning_data, file_map)
    data_04(betalsätt_data, file_map, presentkort_sålda_data)
    data_04_följesedlar(följesedlar_data, file_map)
    data_04_presentkort(presentkort_data, file_map)
    data_05(forsäljning_data, file_map)
    data_06(forsäljning_data, file_map)
    data_07(forsäljning_data, file_map)
    data_08(forsäljning_data, file_map)
    data_09(forsäljning_data, file_map)
    data_10(forsäljning_data, file_map)
    data_11(forsäljning_data, file_map)
    data_12(moms_data, file_map)

    data_99(file_map)

    logger.info(f"All files saved to folder: {export_folder}")

    # Add further export functionality here


def create_resulting_files(forsäljning_data, target_folder):
    file_map = {}

    if not os.path.exists(target_folder):
        os.makedirs(target_folder)

    sales_date = forsäljning_data.iloc[0]["Dok.datum"]
    time = datetime.now(pytz.timezone("Europe/Stockholm")).strftime("%H%M")
    formatted_sales_date = format_sales_date(sales_date)

    butikskoder = (
        forsäljning_data["ButikskodWinbag"]
        .astype(str)
        .str.zfill(2)
        .unique()
    )

    for butikskod in butikskoder:
        file_name = f"{butikskod}_000_{formatted_sales_date}_{time}.TXT"
        file_path = os.path.join(target_folder, file_name)

        open(file_path, "w").close()

        file_map[butikskod] = file_path

    return file_map

def map_serie_to_file_name(serie_value, butikskod_serie_map):
    """
    Map the 'Serie' value to its corresponding 'Butikskod' key based on the map.
    """

    # If the serie_value starts with "AV", transform it
    if serie_value.startswith("AV"):
        first_digit = serie_value[2]  # First number after AV
        remaining_part = serie_value[3:]  # Remaining numbers
        serie_value = f"T{first_digit}0{remaining_part}"  # Insert extra 0
        # print(f"Transformed Serie value: {serie_value}")

    # Reverse lookup: find the key where the value matches the serie_value
    butikskod_value = next(
        (key for key, value in butikskod_serie_map.items() if value == serie_value),
        None,  # Avoid crashing if no match is found
    )

    if butikskod_value is None:
        raise ValueError(f"Serie value {serie_value} not found in mapping.")

    return f"{butikskod_value}"

def data_00(file_map):
    header_row = ["00", "20250111_001", "1.0.0"]

    for target_file in file_map.values():
        # Append the header row to each file
        with open(target_file, "a") as f:
            quoted_row = [f'"{value}"' for value in header_row]
            f.write(",".join(quoted_row) + "\n")

def data_01_02(följesedlar_data, file_map):
    file_data = {}
    current_number = None

    if följesedlar_data is not None:
        # Group data by "Nummer"
        grouped_data = följesedlar_data.groupby("Nummer")

        for number, group in grouped_data:
            # Find the first row with missing `article_id`
            missing_article_row = group[
                group["Referens"].isna() | (group["Referens"] == "")
            ].head(1)

            # Determine the reference value based on missing `article_id`
            if not missing_article_row.empty:
                reference = missing_article_row.iloc[0][
                    "Benämning"
                ]  # Take the "Benämning" from the first missing "Referens"
            else:
                reference = ""  # No missing article_id, set reference to empty string


            # Create the "01" row (unique per "Nummer")
            first_row = group.iloc[0]
            shop_id = first_row["ButikskodWinbag"]  
            #print(f"Shop ID: {shop_id}")
            # Customer numbers are always 4 digits in Winbag (3 -> 0003)
            customer_id = clean_code(first_row["Kundkod"])
            if customer_id:
                customer_id = customer_id.zfill(4)
            date = first_row["Dok.datum"]
            date = datetime.strptime(date, "%d/%m/%Y").strftime("%Y-%m-%d")
            receipt_id = first_row["Nummer"]
            seller_id = first_row["Anställd"]

            butikskod = str(first_row["ButikskodWinbag"]).zfill(2)

            matching_file = file_map.get(butikskod)

            if not matching_file:
                logger.warning(f"No file found for serie {shop_id}. Skipping group.")
                continue

            if matching_file not in file_data:
                file_data[matching_file] = []

            mapped_row_01 = [
                "01",
                f"{shop_id}",
                f"{shop_id}",
                customer_id,
                date,
                reference,  # Set reference from missing "Referens" row or empty string
                receipt_id,
                seller_id,
            ]
            file_data[matching_file].append(mapped_row_01)

            # Create "02" rows only for rows where article_id is present
            for _, row in group.iterrows():
                article_id = row["Referens"]
                if pd.isna(article_id) or article_id == "":
                    # Skip this row if article_id is missing
                    continue

                antal = row["Ant."]
                pris = format_value_as_integer_string(brutto_unit_price(row))
                enhetspris = round(float(row["EnhetsprisExMoms"].replace(",", ".")), 2)
                if antal < 0:
                    enhetspris = f"-{enhetspris}"
                    pris = f"-{pris}"

                # Create "02" row for valid article_id
                mapped_row_02 = [
                    "02",
                    "0",  # TODO Check if this should be something else if its a reference
                    article_id,
                    format_antal_as_integer_string(row["Ant."]),
                    pris,
                    format_value_as_integer_string(enhetspris),
                    row["Moms"].replace("%", "00").replace(" ", ""),
                    format_rabatt_nr(row["Rabatt"]),
                    format_value_as_integer_string(enhetspris),
                ]
                file_data[matching_file].append(mapped_row_02)
    else:
        logger.warning(
            "'Följesedlar.csv' data is missing. Skipping följesedlar processing."
        )

    # Write each set of rows to its corresponding file
    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                # Add quotes around each value
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_03(försäljning_data, file_map):
    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        butiks_nr = row["ButikskodWinbag"]
        kassa_nr = row["ButikskodWinbag"]
        raw_datum = row["Dok.datum"]
        datum = datetime.strptime(raw_datum, "%d/%m/%Y").strftime("%Y-%m-%d")

        mapped_row_03 = ["03", butiks_nr, kassa_nr, datum]

        # ensure only one row per file
        if matching_file not in file_data:
            file_data[matching_file] = mapped_row_03

    _warn_unmatched_butikskoder("data_03", unmatched)

    # write once per file
    for target_file, row in file_data.items():
        with open(target_file, "a") as f:
            quoted_row = [f'"{value}"' for value in row]
            f.write(",".join(quoted_row) + "\n")

from decimal import Decimal


def data_04(betalsätt_data, file_map, presentkort_sålda):
    file_data = {}
    betalmedel_sums = {}
    processed_betalmedel_for_number = {}
    suffix_mapping = {}
    unique_belopp_per_receipt = {}

    # ----------------------------
    # PREPROCESS PRESENTKORT
    # ----------------------------
    presentkort_sålda_data = {}

    if presentkort_sålda is not None:
        for _, row in presentkort_sålda.iterrows():
            kort = str(row["Kundkortskod"])
            betalmedel = row["Betalmedel"]

            belopp = Decimal(str(row["Belopp"]).replace(".", "").replace(",", "."))

            if kort != "nan":
                if betalmedel not in presentkort_sålda_data:
                    presentkort_sålda_data[betalmedel] = Decimal("0")

                presentkort_sålda_data[betalmedel] += belopp

    else:
        logger.warning("presentkort_sålda missing")

    # ----------------------------
    # MAIN LOOP
    # ----------------------------
    for _, row in betalsätt_data.iterrows():

        number = row["Nummer"]
        kod_dokumenttyp = row["Kod för dokumenttyp"]

        betalmedel = row["Betalmedel"]
        bokföringssuffix = clean_code(row["Bokföringssuffix"])

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            logger.warning(f"Missing file mapping: {butikskod}")
            continue

        if matching_file not in file_data:
            file_data[matching_file] = []
            betalmedel_sums[matching_file] = {}
            processed_betalmedel_for_number[matching_file] = {}
            suffix_mapping[matching_file] = {}
            unique_belopp_per_receipt[matching_file] = set()

        if number not in processed_betalmedel_for_number[matching_file]:
            processed_betalmedel_for_number[matching_file][number] = set()

        # keep the first non-empty suffix seen for this betalmedel
        if not suffix_mapping[matching_file].get(betalmedel):
            suffix_mapping[matching_file][betalmedel] = bokföringssuffix

        # ----------------------------
        # SAFE PARSING
        # ----------------------------
        debetbelopp = smart_parse_amount(row["Belopp"])
        kreditbelopp = smart_parse_amount(row["Belopp"])

        # DEBUG: catch corruption early
        # (remove later when stable)
        # print("RAW:", row["Belopp"], "PARSED:", repr(debetbelopp))

        # ----------------------------
        # PRESENTKORT ADDITION (SAFE)
        # ----------------------------
        if betalmedel in presentkort_sålda_data:
            if betalmedel not in betalmedel_sums[matching_file]:
                betalmedel_sums[matching_file][betalmedel] = {
                    "debet": Decimal("0"),
                    "kredit": Decimal("0")
                }

            betalmedel_sums[matching_file][betalmedel]["debet"] += presentkort_sålda_data[betalmedel]

        # ----------------------------
        # UNIQUE KEY LOGIC
        # ----------------------------
        unique_key = (number, betalmedel, kreditbelopp)

        if unique_key not in unique_belopp_per_receipt[matching_file]:

            if betalmedel not in betalmedel_sums[matching_file]:
                betalmedel_sums[matching_file][betalmedel] = {
                    "debet": Decimal("0"),
                    "kredit": Decimal("0")
                }

            if kod_dokumenttyp == 1:
                betalmedel_sums[matching_file][betalmedel]["debet"] += debetbelopp

            elif kod_dokumenttyp == 3:
                betalmedel_sums[matching_file][betalmedel]["kredit"] += abs(kreditbelopp)

            unique_belopp_per_receipt[matching_file].add(unique_key)

        processed_betalmedel_for_number[matching_file][number].add(betalmedel)

    # ----------------------------
    # OUTPUT + DEBUG CHECK
    # ----------------------------
    for matching_file, sums_per_file in betalmedel_sums.items():

        for betalmedel, sums in sums_per_file.items():

            logger.debug(
                f"[FINAL CHECK] {matching_file} {betalmedel} "
                f"debet={repr(sums['debet'])} "
                f"kredit={repr(sums['kredit'])}"
            )

            konto = suffix_mapping[matching_file].get(betalmedel, "")
            if not konto:
                logger.warning(
                    f"No Bokföringssuffix for betalmedel '{betalmedel}' in {matching_file} - "
                    f"set one on the payment method in HiOffice. Writing empty account."
                )

            debetbelopp = format_value_as_integer_string(sums["debet"])
            kreditbelopp = format_value_as_integer_string(sums["kredit"])

            file_data[matching_file].append([
                "04",
                konto,
                betalmedel,
                str(debetbelopp),
                str(kreditbelopp),
            ])

    # ----------------------------
    # WRITE FILES
    # ----------------------------
    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_04_följesedlar(följesedlar_data, file_map):
    file_data = {}
    sums_per_file = {}
    processed_numbers_for_file = {}
    suffix_mapping = {}

    if följesedlar_data is not None:
        for _, row in följesedlar_data.iterrows():
            number = row["Nummer"]
            bokföringssuffix = clean_code(row["Bokföringssuffix"])

            pris_value = smart_parse_amount(row["Netto"])

            debetbelopp = pris_value if pris_value > 0 else Decimal("0")
            kreditbelopp = abs(pris_value) if pris_value < 0 else Decimal("0")

            butikskod = row["ButikskodWinbag"]
            matching_file = file_map.get(butikskod)

            if not matching_file:
                logger.warning(
                    f"Butikskod {butikskod} not found in file_map. Skipping row."
                )
                continue

            if matching_file not in file_data:
                file_data[matching_file] = []
                sums_per_file[matching_file] = {
                    "debet": Decimal("0"),
                    "kredit": Decimal("0")
                }
                processed_numbers_for_file[matching_file] = set()
                suffix_mapping[matching_file] = None

            sums_per_file[matching_file]["debet"] += debetbelopp
            sums_per_file[matching_file]["kredit"] += kreditbelopp

            if not suffix_mapping[matching_file] and bokföringssuffix:
                suffix_mapping[matching_file] = bokföringssuffix

            processed_numbers_for_file[matching_file].add(number)
    else:
        logger.warning(
            "'Följesedlar.csv' data is missing. Skipping följesedlar processing."
        )

    for matching_file, sums in sums_per_file.items():
        konto = suffix_mapping[matching_file]
        if not konto:
            konto = ""
            logger.warning(
                f"No Bokföringssuffix in Följesedlar for {matching_file} - "
                f"set one in HiOffice. Writing empty account."
            )

        debetbelopp = format_value_as_integer_string(sums["debet"])
        kreditbelopp = format_value_as_integer_string(sums["kredit"])

        mapped_row_04 = [
            "04",
            konto,
            "Följesedlar",
            str(debetbelopp),
            str(kreditbelopp),
        ]

        file_data[matching_file].append(mapped_row_04)

    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_04_presentkort(presentkort_data, file_map):
    file_data = {}
    sums_per_file = {}
    account_mapping = {}

    if presentkort_data is not None:
        for _, row in presentkort_data.iterrows():
            #print(F"Processing row: {row.to_dict()}")
            butikskod = row["Butikskod"]

            #print(f"Processing butikskod: {butikskod}")
            #print(f"Serie to butikskod map: {serie_butikskod_map}")

            presentkortskonto = clean_code(row["Presentkortskonto"])

            # Extract transaction type and value
            typ_av_transaktion = row["Kod för kundkortstransaktioner"]
            pris_value = Decimal(row["Belopp"].replace(".", "").replace(",", "."))


            # Determine positive_value and negative_value based on transaction type
            positive_value = abs(pris_value) if typ_av_transaktion == 5 else Decimal("0")
            negative_value = pris_value if typ_av_transaktion == 2 else Decimal("0")

            # Find the matching file in file_list
            #print(f"Butikskod serie: {serie_butikskod_map}, Serie: {serie}")

            butikskod = row["ButikskodWinbag"]
            matching_file = file_map.get(butikskod)

            if not matching_file:
                logger.warning(
                    f"Target file for butikskod {butikskod} not found in file_map. Skipping row."
                )
                continue

            if matching_file not in file_data:
                file_data[matching_file] = []
                sums_per_file[matching_file] = {"positive": Decimal("0"), "negative": Decimal("0")}
                account_mapping[matching_file] = None

            # Update sums
            sums_per_file[matching_file]["positive"] += positive_value
            sums_per_file[matching_file]["negative"] += negative_value

            if not account_mapping[matching_file] and presentkortskonto:
                account_mapping[matching_file] = presentkortskonto

    else:
        logger.warning(
            "'Presentkort_used.csv' data is missing. Skipping presentkort processing."
        )

    # Add the "04" rows based on stored sums for each matching file
    for matching_file, sums in sums_per_file.items():
        konto = account_mapping[matching_file]
        if not konto:
            logger.warning(f"No Presentkortskonto found for file {matching_file}")
            continue
        positive_value = format_value_as_integer_string(sums["positive"])
        negative_value = format_value_as_integer_string(sums["negative"])
        mapped_row_04 = [
            "04",
            konto,
            "Presentkort",
            "0",
            str(positive_value),
        ]
        file_data[matching_file].append(mapped_row_04)

    # Write each set of rows to its corresponding file
    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                # Add quotes around each value
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_05(försäljning_data, file_map):
    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        butiks_nr = row["ButikskodWinbag"]
        kassa_nr = row["ButikskodWinbag"]
        raw_datum = row["Dok.datum"]
        datum = datetime.strptime(raw_datum, "%d/%m/%Y").strftime("%Y-%m-%d")

        mapped_row_05 = ["05", butiks_nr, kassa_nr, datum]

        # only keep one per file
        if matching_file not in file_data:
            file_data[matching_file] = mapped_row_05

    _warn_unmatched_butikskoder("data_05", unmatched)

    # write once per file
    for target_file, row in file_data.items():
        with open(target_file, "a") as f:
            f.write(",".join(f'"{v}"' for v in row) + "\n")

def data_06(försäljning_data, file_map):
    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        artikelNr = row["Referens"]
        antal = row["Enh.1"]
        pris = row["Pris "]
        tid = format_time(row["Timme"])
        säljare = row["Anställd"]
        moms = row["Moms"].replace("%", "00").replace(" ", "")
        kod_doktyp = row["Kod för dokumenttyp"]

        # keep your original logic EXACTLY
        if kod_doktyp == 3:
            antal = -antal

        mapped_row_06 = [
            "06",
            artikelNr,
            format_antal_as_integer_string(antal),
            format_value_as_integer_string(pris),
            tid,
            säljare,
            moms,
        ]

        if matching_file not in file_data:
            file_data[matching_file] = []

        file_data[matching_file].append(mapped_row_06)

    _warn_unmatched_butikskoder("data_06", unmatched)

    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_07(försäljning_data, file_map):
    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        butiks_nr = row["ButikskodWinbag"]
        kassa_nr = row["ButikskodWinbag"]
        raw_datum = row["Dok.datum"]
        datum = datetime.strptime(raw_datum, "%d/%m/%Y").strftime("%Y-%m-%d")

        mapped_row_07 = ["07", butiks_nr, kassa_nr, datum]

        # one per file
        if matching_file not in file_data:
            file_data[matching_file] = mapped_row_07

    _warn_unmatched_butikskoder("data_07", unmatched)

    # write once per file
    for target_file, row in file_data.items():
        with open(target_file, "a") as f:
            f.write(",".join(f'"{v}"' for v in row) + "\n")

def data_08(försäljning_data, file_map):
    file_data = {}
    varugrupp_data = {}
    unmatched = {}
    dropped_nan_varugrupp = 0

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        antal = int(row["Enh.1"])

        pris = Decimal(row["Netto"].replace(".", "").replace(",", "."))

        moms = row["Moms"].replace("%", "00").replace(" ", "")

        varugrupp = row["Varugruppskod"]
        if varugrupp and not math.isnan(float(varugrupp)):
            varugrupp = int(float(varugrupp))
        else:
            varugrupp = "NaN"

        kod_doktyp = row["Kod för dokumenttyp"]

        if matching_file not in file_data:
            file_data[matching_file] = []

        if matching_file not in varugrupp_data:
            varugrupp_data[matching_file] = {}

        if varugrupp not in varugrupp_data[matching_file]:
            varugrupp_data[matching_file][varugrupp] = {"antal": 0, "total_pris": 0}

        if kod_doktyp == 3:
            antal = -antal
            pris = -pris

        varugrupp_data[matching_file][varugrupp]["antal"] += antal
        varugrupp_data[matching_file][varugrupp]["total_pris"] += pris

    _warn_unmatched_butikskoder("data_08", unmatched)

    # build output rows
    for target_file, rows in file_data.items():

        for varugrupp, data in varugrupp_data[target_file].items():

            if varugrupp == "NaN":
                dropped_nan_varugrupp += 1
                continue

            mapped_row_08 = [
                "08",
                varugrupp,
                format_antal_as_integer_string(data["antal"]),
                format_value_as_integer_string(data["total_pris"]),
                moms,
            ]

            rows.append(mapped_row_08)

        with open(target_file, "a") as f:
            for row in rows:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

    if dropped_nan_varugrupp:
        logger.warning(
            f"data_08: {dropped_nan_varugrupp} varugrupp group(s) had an unparseable "
            f"Varugruppskod and were dropped from output."
        )

def data_09(försäljning_data, file_map):

    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        butiks_nr = row["ButikskodWinbag"]
        kassa_nr = row["ButikskodWinbag"]
        raw_datum = row["Dok.datum"]
        datum = datetime.strptime(raw_datum, "%d/%m/%Y").strftime("%Y-%m-%d")

        mapped_row_09 = ["09", butiks_nr, kassa_nr, datum]

        if matching_file not in file_data:
            file_data[matching_file] = mapped_row_09

    _warn_unmatched_butikskoder("data_09", unmatched)

    for target_file, row in file_data.items():
        with open(target_file, "a") as f:
            quoted_row = [f'"{value}"' for value in row]
            f.write(",".join(quoted_row) + "\n")

def data_10(försäljning_data, file_map):
    file_data = {}
    time_interval_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        antal = int(row["Enh.1"])

        pris = Decimal(row["Netto"].replace(".", "").replace(",", "."))
        tid = row["Timme"]

        if matching_file not in file_data:
            file_data[matching_file] = []

        if matching_file not in time_interval_data:
            time_interval_data[matching_file] = {}

        hour, minute, _ = tid.split(":")
        hour = int(hour)

        start_time = f"{hour}.00"
        end_time = f"{hour + 1}.00" if hour + 1 < 24 else "0.00"

        time_interval = f"{start_time} - {end_time}"

        if time_interval not in time_interval_data[matching_file]:
            time_interval_data[matching_file][time_interval] = {
                "antal": 0,
                "total_pris": 0,
            }

        time_interval_data[matching_file][time_interval]["antal"] += antal
        time_interval_data[matching_file][time_interval]["total_pris"] += pris

    _warn_unmatched_butikskoder("data_10", unmatched)

    for target_file, time_data in time_interval_data.items():
        for time_interval, data in time_data.items():

            mapped_row_10 = [
                "10",
                time_interval,
                format_value_as_integer_string(data["antal"]),
                format_value_as_integer_string(data["total_pris"]),
            ]

            file_data[target_file].append(mapped_row_10)

        with open(target_file, "a") as f:
            for row in file_data[target_file]:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_11(försäljning_data, file_map):

    file_data = {}
    unmatched = {}

    for _, row in försäljning_data.iterrows():

        butikskod = row["ButikskodWinbag"]
        matching_file = file_map.get(butikskod)

        if not matching_file:
            unmatched[butikskod] = unmatched.get(butikskod, 0) + 1
            continue

        butiks_nr = row["ButikskodWinbag"]
        kassa_nr = row["ButikskodWinbag"]
        raw_datum = row["Dok.datum"]
        datum = datetime.strptime(raw_datum, "%d/%m/%Y").strftime("%Y-%m-%d")

        if matching_file not in file_data:
            file_data[matching_file] = []

        mapped_row_11 = ["11", butiks_nr, kassa_nr, datum]
        file_data[matching_file].append(mapped_row_11)

    _warn_unmatched_butikskoder("data_11", unmatched)

    for target_file in file_data.keys():
        with open(target_file, "a") as f:
            quoted_row = [f'"{value}"' for value in mapped_row_11]
            f.write(",".join(quoted_row) + "\n")

def data_12(moms_data, file_map):

    file_data = {}

    for _, row in moms_data.iterrows():

        butikskod = row["ButikskodMomsWinbag"]

        # The Moms file can start with an empty summary row (only Datum and
        # zero amounts filled in). It has no shop and nothing to export.
        if pd.isna(butikskod) or str(butikskod).strip() == "":
            logger.debug(f"Skipping Moms row without ButikskodMomsWinbag: {row.to_dict()}")
            continue

        matching_file = file_map.get(butikskod)
        if not matching_file:
            logger.warning(
                f"Butikskod {butikskod} not found in file_map. Skipping row."
            )
            continue

        moms = row["Moms"].replace("%", "00").replace(" ", "")
        basbelopp = row["Basbelopp"].replace(".", "").replace(",", ".")
        moms_2 = row["Moms_2"].replace(".", "").replace(",", ".")
        total_belopp = row["Totalbelopp"].replace(".", "").replace(",", ".")

        if matching_file not in file_data:
            file_data[matching_file] = []

        basbelopp = format_value_as_integer_string(basbelopp)
        moms_2 = format_value_as_integer_string(moms_2)
        total_belopp = format_value_as_integer_string(total_belopp)

        mapped_row_12 = [
            "12",
            moms,
            basbelopp,
            moms_2,
            total_belopp,
        ]

        file_data[matching_file].append(mapped_row_12)

    for target_file, rows in file_data.items():
        with open(target_file, "a") as f:
            for row in rows:
                quoted_row = [f'"{value}"' for value in row]
                f.write(",".join(quoted_row) + "\n")

def data_99(file_map):
    footer_row = ["99"]

    for target_file in file_map.values():
        # Append the footer row to each file
        with open(target_file, "a") as f:
            quoted_row = [f'"{value}"' for value in footer_row]
            f.write(",".join(quoted_row) + "\n")

def format_time(tid):
    hour, minute, _ = tid.split(":")
    return f"{hour}{minute}"

def brutto_unit_price(row):
    """Unit price incl. VAT after discount, for Bruttopris on post type 02.

    "Pris " is the list price before discount, so it is wrong on discounted
    rows. "Netto" is the line total incl. VAT with the discount applied, so
    Netto / Ant. is the discounted unit price. Falls back to "Pris " if
    Netto or Ant. is missing or zero.
    """
    try:
        # Swedish number format: "." is the thousands separator ("1.500"), "," the decimal.
        netto = Decimal(str(row["Netto"]).strip().replace(" ", "").replace(".", "").replace(",", "."))
        antal = Decimal(str(row["Ant."]).strip().replace(",", "."))
        if antal == 0 or not netto.is_finite():
            raise ValueError("zero quantity or missing Netto")
        return abs(netto / antal).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except Exception as e:
        logger.warning(
            f"Could not compute brutto from Netto {row['Netto']!r} / Ant. {row['Ant.']!r} "
            f"({e}), using Pris {row['Pris ']!r}"
        )
        return row["Pris "]


def format_value_as_integer_string(value):
    value_str = str(value).replace(",", ".")  # convert decimal comma

    if "." in value_str:
        parts = value_str.split(".")

        # Join everything except last part = handles thousand separators
        integer_part = "".join(parts[:-1])
        decimal_part = parts[-1]

        # Ensure exactly 2 decimal digits
        decimal_part = decimal_part.ljust(2, "0")[:2]

        formatted_value = integer_part + decimal_part
    else:
        formatted_value = value_str + "00"

    return formatted_value

def format_antal_as_integer_string(value):
    value_str = str(value).replace(",", ".")  # In case commas are used for decimals
    if "." in value_str:
        # Remove the decimal and append missing digits if necessary
        integer_part, decimal_part = value_str.split(".")
        decimal_part = decimal_part.ljust(2, "0")  # Ensure at least 2 digits
        formatted_value = integer_part + decimal_part
    else:
        # No decimal point, just add "000"
        formatted_value = value_str + "000"

    return formatted_value

def format_rabatt_nr(rabatt_nr):
    """Return the discount percent with 2 implied decimals, per the Winbag spec
    for post type 02: 10% -> "1000", 52,4% -> "5240", 0% -> "0000".

    The field is information only; Winbag uses the prices on the row, which
    already have the discount deducted.

    pandas reads the Rabatt column as text if any cell is not a plain integer
    (e.g. "52,4"), and as float if any cell is empty, so accept ints, floats,
    NaN and strings with comma decimals or a trailing "%".
    """
    if rabatt_nr is None or (isinstance(rabatt_nr, float) and math.isnan(rabatt_nr)):
        return "0000"

    text = str(rabatt_nr).strip().replace("%", "").replace(" ", "").replace(",", ".")
    if text == "" or text.lower() == "nan":
        return "0000"

    try:
        value = Decimal(text)
    except Exception:
        logger.warning(f"Could not parse Rabatt value {rabatt_nr!r}, using 0000")
        return "0000"

    hundredths = value * 100
    if hundredths != hundredths.to_integral_value():
        # More than 2 decimals does not fit the format. Only happens for
        # odd percentages like 96,9697; the field is information only.
        hundredths = hundredths.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        logger.warning(f"Rabatt {rabatt_nr!r} has more than 2 decimals, written as {hundredths}")

    return str(int(hundredths)).zfill(4)

def format_sales_date(sales_date):
    
    # Parse the combined date and time string into a datetime object
    date_obj = datetime.strptime(sales_date, "%d/%m/%Y")
    
    # Format the datetime object into the desired format: YYMMDD_HHMM
    return date_obj.strftime("%y%m%d")

def smart_parse_amount(amount):
    """Parses strings like '1.490', '1,490', '1490', etc. intelligently."""
    s = str(amount).strip()

    # European style: comma as decimal separator
    if "," in s:
        return Decimal(s.replace(".", "").replace(",", "."))

    # Dot is present
    elif "." in s:
        parts = s.split(".")
        if len(parts[-1]) == 3 and len(parts[0]) <= 3:
            # Dot is probably a thousands separator: '1.490' → 1490
            return Decimal(s.replace(".", "").replace(",", "."))
        elif len(parts[-1]) == 2:
            # Looks like decimal part: '1.49' → 1.49
            return Decimal(s)
        else:
            # Defensive fallback
            try:
                return Decimal(s)
            except ValueError:
                logger.warning(f"Failed to parse amount: {s}")
                return Decimal(0)

    # No dot or comma — just a raw number
    return Decimal(s)


