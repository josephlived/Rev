"""
SEC Ledger - Streamlit app entry point.

Run with:
    streamlit run app.py
"""
import datetime
import os
from io import BytesIO

import pandas as pd
import requests
import streamlit as st
from openpyxl.styles import Font
from streamlit.errors import StreamlitSecretNotFoundError

import config
import edgar
import russell
import settings
import shared_list
from config import SHARED_LIST_FOLDER_NAME, SHARED_LIST_MAX_AGE_DAYS, TARGET_FORMS


EMPTY_DISPLAY = "-"


def _parse_export_date(value):
    raw = str(value).strip()
    if not raw or raw == EMPTY_DISPLAY:
        return None
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.datetime.strptime(raw, fmt)
        except ValueError:
            continue
    parsed = pd.to_datetime(raw, errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.to_pydatetime()


def _format_filed_date(value) -> str:
    raw = str(value).strip()
    if not raw:
        return ""
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            parsed = datetime.datetime.strptime(raw, fmt)
            return f"{parsed.month}/{parsed.day}/{parsed.year}"
        except ValueError:
            continue
    parsed = pd.to_datetime(raw, errors="coerce")
    if pd.isna(parsed):
        return raw
    return f"{parsed.month}/{parsed.day}/{parsed.year}"


def _format_meeting_date(value) -> str:
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return str(value).strip() if str(value).strip() else ""
    return f"{parsed.strftime('%B')} {parsed.day}, {parsed.year}"


def _build_display(df: pd.DataFrame) -> pd.DataFrame:
    """Reorder and rename columns for the results table."""
    out = pd.DataFrame()
    out["Date Filed"] = df["date_filed"].apply(_format_filed_date)
    out["Form Type"] = df["form_type"]
    out["Company"] = df["company_name"]
    out["Ticker"] = df["ticker"]
    out["Index"] = df["index_name"].replace("", EMPTY_DISPLAY)
    out["CIK"] = df["cik"]
    out["Meeting Type"] = df["meeting_type"].replace("", EMPTY_DISPLAY)
    out["Meeting Date"] = df["meeting_date"].apply(_format_meeting_date).replace("", EMPTY_DISPLAY)
    out["Filing"] = df["filing_url"].fillna("")
    return out


def _build_export_df(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame()
    out["Date Filed"] = df["date_filed"].apply(_parse_export_date)
    out["Form Type"] = df["form_type"]
    out["Company"] = df["company_name"]
    out["Ticker"] = df["ticker"]
    out["Index"] = df["index_name"].replace("", "")
    out["CIK"] = df["cik"]
    out["Meeting Type"] = df["meeting_type"].replace("", "")
    out["Meeting Date"] = df["meeting_date"].apply(_parse_export_date)
    out["Filing"] = df["filing_url"].fillna("")
    return out


def _build_excel_bytes(df: pd.DataFrame) -> bytes:
    output = BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="Filings")
        worksheet = writer.sheets["Filings"]

        filing_col_idx = None
        date_col_idxs = []
        for idx, cell in enumerate(worksheet[1], start=1):
            if cell.value == "Filing":
                filing_col_idx = idx
            if cell.value in {"Date Filed", "Meeting Date"}:
                date_col_idxs.append(idx)

        for column_cells in worksheet.columns:
            max_length = 0
            column_letter = column_cells[0].column_letter
            for cell in column_cells:
                if cell.value is None:
                    value = ""
                elif hasattr(cell.value, "strftime"):
                    value = f"{cell.value.month}/{cell.value.day}/{cell.value.year}"
                else:
                    value = str(cell.value)
                max_length = max(max_length, len(value))
            worksheet.column_dimensions[column_letter].width = min(max(max_length + 2, 12), 80)

        for col_idx in date_col_idxs:
            for row_idx in range(2, worksheet.max_row + 1):
                cell = worksheet.cell(row=row_idx, column=col_idx)
                if cell.value is not None:
                    cell.number_format = "m/d/yyyy"

        if filing_col_idx is not None:
            for row_idx in range(2, worksheet.max_row + 1):
                cell = worksheet.cell(row=row_idx, column=filing_col_idx)
                if isinstance(cell.value, str) and cell.value.startswith("http"):
                    cell.hyperlink = cell.value
                    cell.style = "Hyperlink"
                    cell.font = Font(color="0563C1", underline="single")

    output.seek(0)
    return output.getvalue()


def _show_zero_match_diagnostics(
    raw_df: pd.DataFrame,
    selected_form_df: pd.DataFrame,
    selected_forms_set: set[str],
    cik_set: set[str],
    date_label: str,
    source_label: str,
) -> None:
    st.info(
        f"No filings matched for **{date_label}**.\n\n"
        f"- **{len(raw_df):,}** total filings parsed from **{source_label}**\n"
        f"- **{len(selected_form_df):,}** matched the selected form types "
        f"({', '.join(sorted(selected_forms_set))})\n"
        f"- **0** of those had a CIK in your **{len(cik_set):,}**-company list"
    )

    if selected_form_df.empty:
        st.caption(
            "The index loaded successfully, but none of its rows matched your selected form types. "
            "That usually means the day had no matching forms, or the source file was not the daily form index you expected."
        )
        form_counts = raw_df["form_type"].value_counts().head(12).reset_index()
        if not form_counts.empty:
            form_counts.columns = ["Form Type", "Count"]
            st.dataframe(form_counts, hide_index=True, width="stretch")
    else:
        st.caption(
            "These filings matched the selected form types but were not in your constituent list:"
        )
        st.dataframe(
            selected_form_df[["form_type", "company_name", "cik"]].reset_index(drop=True),
            hide_index=True,
            width="stretch",
        )


def _get_anthropic_api_key() -> str:
    env_key = os.environ.get("ANTHROPIC_API_KEY", "")
    if env_key:
        return env_key
    if config.IS_DESKTOP:
        return settings.get_api_key()
    try:
        return st.secrets.get("ANTHROPIC_API_KEY", "")
    except StreamlitSecretNotFoundError:
        return ""


def _render_api_key_form() -> None:
    """Desktop only: let the user save their own key on this computer."""
    with st.form("api_key_form", clear_on_submit=True, border=False):
        new_key = st.text_input(
            "Anthropic API key", type="password", placeholder="sk-ant-..."
        )
        submitted = st.form_submit_button("Save key on this computer", width="stretch")
    st.caption(
        "Saved only on this computer, in your own user folder. "
        "Get a key at console.anthropic.com."
    )
    if submitted:
        new_key = new_key.strip()
        if not new_key:
            st.warning("Paste your API key first.")
            return
        with st.spinner("Checking key..."):
            error = edgar.test_api_key(new_key)
        if error:
            st.error(f"That key didn't work, so it wasn't saved: {error}")
            return
        settings.set_api_key(new_key)
        # Already validated: skip the second check on rerun
        st.session_state.setdefault("anthropic_key_validation", {})[new_key] = None
        st.rerun()


def _render_shared_list_status() -> str:
    """Desktop only: show the shared Teams folder and its newest list.
    Returns the folder to load from, or '' when none is set up."""
    folder = settings.get_shared_folder()
    # Search once per session; a failed search would otherwise rescan every rerun
    if not folder and not st.session_state.get("shared_list_searched"):
        st.session_state["shared_list_searched"] = True
        with st.spinner("Looking for the shared folder..."):
            folder = shared_list.search_folder()
        if folder:
            settings.set_shared_folder(folder)

    backup = shared_list.backup_info()
    backup_note = (
        f" Your saved copy of **{backup['name']}** will be used instead." if backup else ""
    )
    if folder:
        try:
            newest = shared_list.newest_file(folder)
        except OSError:
            st.warning(f"Can't reach the shared folder right now.{backup_note}")
        else:
            if newest is None:
                st.warning(f"There's no .xlsx or .csv file in the shared folder yet.{backup_note}")
            else:
                st.success(
                    f"Shared list: **{newest.name}**\n\n"
                    f"Saved {shared_list.format_date(newest.modified)} "
                    f"({int(newest.age_days)} days ago)"
                )
                if shared_list.is_stale(newest.modified):
                    st.warning(
                        f"This list is over {SHARED_LIST_MAX_AGE_DAYS} days old. Has there "
                        "been a rebalance? Save a fresh FactSet export to the shared folder."
                    )
    else:
        st.info(
            f"Shared folder **{SHARED_LIST_FOLDER_NAME}** not found. In Teams, open the "
            "channel's **Files**, select the folder and click **Add shortcut to OneDrive** "
            "(or **Sync**), then click **Search again**. Or paste its path below."
        )

    with st.expander("Shared folder settings", expanded=not folder):
        if folder:
            st.caption(f"Folder: `{folder}`")
        new_path = st.text_input(
            "Folder path",
            placeholder=rf"C:\Users\you\OneDrive - Company\{SHARED_LIST_FOLDER_NAME}",
            help="In File Explorer: Shift + right-click the folder → Copy as path, then paste it here.",
        )
        col1, col2 = st.columns(2)
        if col1.button("Use this folder", width="stretch"):
            try:
                shared_list.set_folder(new_path)
                st.rerun()
            except shared_list.SharedListError as exc:
                st.error(str(exc))
        if col2.button("Search again", width="stretch"):
            settings.clear_shared_folder()
            st.session_state["shared_list_searched"] = False
            st.rerun()
    return folder


_REVIEW_STATUS = {"unconfirmed": "Not confirmed", "not_found": "Not found", "error": "Error"}


def _show_date_review(df: pd.DataFrame) -> None:
    """API Parsing: a summary line, and the DEF 14As whose date was left blank."""
    def14a = df[df["parsing_method"] != ""]
    review = def14a[def14a["date_check_kind"] != ""]
    confirmed = (def14a["parsing_method"] == "api").sum()
    st.caption(f"{len(def14a)} DEF 14A · {confirmed} confirmed · {len(review)} review")
    if review.empty:
        return
    st.warning(f"{len(review)} meeting date(s) need review")
    table = pd.DataFrame({
        "Company": review["company_name"],
        "Status": review["date_check_kind"].map(_REVIEW_STATUS),
        "Ledger date": review["date_check"].str.removeprefix("Ledger: "),
        "Note": review.apply(
            lambda r: r["claude_error"] if r["date_check_kind"] == "error" else "", axis=1
        ),
        "Filing": review["filing_url"],
    })
    if not table["Note"].str.len().any():
        table = table.drop(columns="Note")
    st.dataframe(
        table, hide_index=True, width="stretch",
        column_config={"Filing": st.column_config.LinkColumn("Filing", display_text="open")},
    )


def _mode_uses_api(parsing_mode: str) -> bool:
    return parsing_mode == edgar.PARSING_MODE_API


def _get_cached_api_validation(api_key: str) -> str | None:
    cache = st.session_state.setdefault("anthropic_key_validation", {})
    if api_key not in cache:
        cache[api_key] = edgar.test_api_key(api_key)
    return cache[api_key]


st.set_page_config(
    page_title="SEC Ledger",
    page_icon="📋",
    layout="wide",
)

st.title("📋 SEC Ledger")
st.caption(
    "Tracks key SEC filings for US Market Coverage"
)

with st.sidebar:
    st.header("Settings")

    yesterday = datetime.date.today() - datetime.timedelta(days=1)
    col1, col2 = st.columns(2)
    start_date = col1.date_input(
        "From",
        value=yesterday,
        min_value=datetime.date(1996, 1, 1),
        max_value=datetime.date.today(),
    )
    end_date = col2.date_input(
        "To",
        value=yesterday,
        min_value=datetime.date(1996, 1, 1),
        max_value=datetime.date.today(),
    )
    if end_date < start_date:
        st.warning("'To' date must be on or after 'From' date.")
        end_date = start_date

    st.divider()

    st.subheader("Source")
    index_source = st.radio(
        "Choose how to load the EDGAR daily index",
        options=["Fetch from SEC", "Upload .idx file"],
        index=0,
        label_visibility="collapsed",
        help="Use SEC directly by default, or drag a downloaded form.YYYYMMDD.idx (or company.YYYYMMDD.idx) file here when SEC blocks access.",
    )
    idx_file = None
    if index_source == "Upload .idx file":
        idx_file = st.file_uploader(
            "Upload SEC daily index (.idx)",
            type=["idx"],
            help="Drag and drop a SEC form daily index file, such as form.20260330.idx.",
        )
        if idx_file:
            st.success(f"Using uploaded daily index: {idx_file.name}")
        else:
            st.caption("Upload a SEC daily form index file to bypass the SEC fetch step.")

    st.divider()

    st.subheader("Form Types")
    selected_forms = st.multiselect(
        "Select form types to collate",
        options=sorted(TARGET_FORMS),
        default=[],
        help="Choose which filing types to include. Deselect any you do not need.",
        placeholder="Choose options",
        label_visibility="collapsed",
    )
    if not selected_forms:
        st.warning("Select at least one form type.")

    selected_forms_set = set(selected_forms)

    st.divider()

    st.subheader("Constituent List")
    shared_folder = _render_shared_list_status() if config.IS_DESKTOP else ""
    uploaded_file = st.file_uploader(
        "Upload a different list for this run" if shared_folder else "Upload your Excel/CSV list",
        type=["xlsx", "xls", "csv"],
        help=(
            "Upload a file with a 'CIK' or 'Ticker' column and optionally an 'Index' "
            "column (for example 'Russell 1000' or 'S&P 500'). "
            + (
                "An upload overrides the shared list for this run."
                if shared_folder
                else "If no file is uploaded, the app uses the iShares IWV (Russell 3000) list."
            )
        ),
    )
    if uploaded_file:
        st.success(f"Using uploaded file: {uploaded_file.name}")
    elif not shared_folder:
        st.caption("No file uploaded - using iShares IWV (Russell 3000).")

    st.divider()

    if not uploaded_file and not shared_folder:
        st.subheader("Russell 3000 Cache")
        info = russell.cache_info()
        if info["exists"]:
            st.success(
                f"Cached - {info['ticker_count']} tickers\n\n"
                f"Updated: {info['updated_at']}\n\n"
                f"Age: {info['age_days']} days"
            )
            if info["unmatched"]:
                with st.expander(f"{len(info['unmatched'])} holdings skipped (no SEC match)"):
                    st.caption(
                        "These IWV holdings have no ticker in SEC's company list, "
                        "usually rights, delisted shares, or companies that don't file with the SEC."
                    )
                    st.dataframe(
                        pd.DataFrame(info["unmatched"], columns=["Ticker", "Name"]),
                        hide_index=True,
                        width="stretch",
                    )
        else:
            st.warning("No cache - will download on first fetch.")

        refresh_btn = st.button(
            "Refresh Russell 3000 List",
            width="stretch",
            help="Force re-download of the iShares IWV holdings.",
        )
    else:
        refresh_btn = False

    st.divider()

    st.subheader("Meeting Parsing")
    parsing_mode = st.selectbox(
        "Choose how DEF 14A meeting details are parsed",
        options=edgar.PARSING_MODES,
        index=edgar.PARSING_MODES.index(edgar.PARSING_MODE_REGEX),
        label_visibility="collapsed",
        help="Regex is free; API Parsing reads every DEF 14A with Ledger's AI.",
    )

    api_key = ""
    api_available = False
    key_error = ""

    if _mode_uses_api(parsing_mode):
        api_key = _get_anthropic_api_key()
        key_is_saved = config.IS_DESKTOP and bool(api_key) and api_key == settings.get_api_key()
        if api_key:
            key_error = _get_cached_api_validation(api_key)
            if key_error:
                st.error(f"API key error: {key_error}")
                api_key = ""
            else:
                api_available = True
                st.success("API Parsing ready")
            if key_is_saved and st.button("Remove saved API key", width="stretch"):
                settings.clear_api_key()
                st.rerun()
        elif config.IS_DESKTOP:
            _render_api_key_form()
        else:
            st.caption(
                "No API key found. Add `ANTHROPIC_API_KEY` to Streamlit secrets or environment variables."
            )

        if parsing_mode == edgar.PARSING_MODE_API and not api_available:
            st.warning("API Parsing is selected, but no valid Anthropic key is available.")
    else:
        st.caption("Regex Parsing is selected. No API calls will be made.")

    st.divider()
    fetch_btn = st.button(
        "Fetch Filings",
        width="stretch",
        type="primary",
        disabled=(
            not selected_forms
            or (index_source == "Upload .idx file" and idx_file is None)
            or (parsing_mode == edgar.PARSING_MODE_API and not api_available)
        ),
    )

    st.divider()
    st.caption("Data sources: SEC EDGAR and iShares IWV ETF\n\nRate-limited to <=8 req/s per SEC guidelines.")

if refresh_btn:
    with st.spinner("Downloading Russell 3000 list..."):
        status_box = st.empty()

        def _log(msg):
            status_box.info(msg)

        try:
            russell.load_russell_ciks(force_refresh=True, progress_cb=_log)
            refresh_error = None
        except Exception as exc:
            refresh_error = exc
        status_box.empty()

    if refresh_error is None:
        st.success("Russell 3000 cache refreshed.")
        st.rerun()
    st.error(
        f"Could not refresh the Russell 3000 list: {refresh_error}\n\n"
        "Your previously saved list (if any) has not been changed."
    )

if fetch_btn:
    if parsing_mode == edgar.PARSING_MODE_API and not api_available:
        st.error("API Parsing requires a valid Anthropic API key before fetching can start.")
        st.stop()

    session = requests.Session()
    # Shown after the status box closes so they stay visible
    constituent_warnings: list[str] = []

    if uploaded_file:
        constituent_source_label = uploaded_file.name
        with st.status(f"Loading constituent list from {uploaded_file.name}...", expanded=False) as status:
            try:
                cik_set, ticker_from_cik, index_from_cik = russell.load_from_excel(
                    uploaded_file, warn_cb=constituent_warnings.append
                )
                status.update(
                    label=f"Loaded {len(cik_set)} companies from {uploaded_file.name}",
                    state="complete",
                )
            except Exception as exc:
                status.update(label="Failed to load uploaded file", state="error")
                st.error(f"Could not read constituent file: {exc}")
                st.stop()
    elif shared_folder:
        with st.status("Loading constituent list from the shared folder...", expanded=False) as status:
            try:
                cik_set, ticker_from_cik, index_from_cik, constituent_source_label = (
                    shared_list.load_constituents(
                        shared_folder, warn_cb=constituent_warnings.append
                    )
                )
                status.update(
                    label=f"Loaded {len(cik_set)} companies from {constituent_source_label}",
                    state="complete",
                )
            except Exception as exc:
                # Not falling back to iShares: results would silently use a
                # different (approximate) universe
                status.update(label="Failed to load the shared constituent list", state="error")
                st.error(
                    f"Could not load the shared constituent list: {exc}\n\n"
                    "To run anyway, upload the list in the sidebar."
                )
                st.stop()
    else:
        constituent_source_label = "iShares IWV (Russell 3000)"
        with st.status("Loading Russell 3000 list...", expanded=False) as status:
            r3k_log = st.empty()

            def _r3k_log(msg):
                r3k_log.write(msg)

            try:
                cik_set, ticker_from_cik, index_from_cik = russell.load_russell_ciks(
                    progress_cb=_r3k_log, warn_cb=constituent_warnings.append
                )
                status.update(
                    label=f"Russell 3000 loaded - {len(cik_set)} companies",
                    state="complete",
                )
            except Exception as exc:
                status.update(label="Failed to load Russell 3000", state="error")
                st.error(f"Could not load Russell 3000 list: {exc}")
                st.stop()

    for warning in constituent_warnings:
        st.warning(warning)

    date_label = str(start_date) if start_date == end_date else f"{start_date} - {end_date}"
    source_label = "SEC EDGAR"
    skipped_dates: list[datetime.date] = []

    if index_source == "Upload .idx file":
        source_label = idx_file.name
        with st.status(f"Parsing uploaded daily index {idx_file.name}...", expanded=False) as status:
            try:
                raw_df = edgar.parse_daily_index_file(idx_file).drop_duplicates()
                status.update(
                    label=f"Uploaded daily index parsed - {len(raw_df):,} total filings",
                    state="complete",
                )
            except Exception as exc:
                status.update(label="Daily index parse error", state="error")
                st.error(f"Could not parse uploaded .idx file: {exc}")
                st.stop()
    else:
        dates_to_fetch = []
        current = start_date
        while current <= end_date:
            if current.weekday() < 5:
                dates_to_fetch.append(current)
            current += datetime.timedelta(days=1)

        if not dates_to_fetch:
            st.warning("The selected date range contains no weekdays. Please pick a range that includes at least one weekday.")
            st.stop()

        all_raw: list[pd.DataFrame] = []
        blocked_dates: list[tuple[datetime.date, edgar.SecAccessError]] = []
        # Business days with no SEC list at all (not published yet), and days
        # read from company.idx because the SEC published only that file
        missing_dates: list[datetime.date] = []
        company_index_dates: list[datetime.date] = []
        fetch_label = (
            f"Fetching EDGAR daily index for {date_label}..."
            if len(dates_to_fetch) == 1
            else f"Fetching EDGAR daily index ({len(dates_to_fetch)} days)..."
        )
        with st.status(fetch_label, expanded=False) as status:
            for i, day in enumerate(dates_to_fetch, 1):
                if len(dates_to_fetch) > 1:
                    status.update(label=f"Fetching {day} ({i}/{len(dates_to_fetch)})...")
                try:
                    day_df = edgar.fetch_daily_index(day, session)
                    all_raw.append(day_df)
                    if day_df.attrs.get("index_file") == "company":
                        company_index_dates.append(day)
                except (ValueError, edgar.SecAccessError) as exc:
                    # SEC serves HTTP 403 (not 404) for a daily index that does not
                    # exist. On a holiday that's expected; on a business day it
                    # means the SEC hasn't published it (yet), so say so. A genuine
                    # block is caught after the loop, when no day succeeded.
                    (skipped_dates if edgar.sec_closed(day) else missing_dates).append(day)
                    if isinstance(exc, edgar.SecAccessError):
                        blocked_dates.append((day, exc))
                except Exception as exc:
                    status.update(label="Fetch error", state="error")
                    st.error(f"EDGAR fetch error on {day}: {exc}")
                    st.stop()

            if not all_raw:
                if missing_dates:
                    status.update(label="SEC filing list not available", state="error")
                    st.error(
                        "The SEC has no filing list for "
                        + ", ".join(f"{d:%a %b %d, %Y}" for d in missing_dates)
                        + (" (business day, not a holiday)." if len(missing_dates) == 1
                           else " (business days, not holidays).")
                        + " Either it isn't published yet "
                        "or the SEC is blocking access. Try again later, or switch the "
                        "sidebar source to `Upload .idx file` and drag in the SEC index manually."
                    )
                    missing_urls = [e.url for d, e in blocked_dates if d in missing_dates]
                    if missing_urls:
                        st.caption(f"Checked URL: {missing_urls[0]}")
                elif blocked_dates:
                    _, first_exc = blocked_dates[0]
                    status.update(label="SEC access denied", state="error")
                    st.error(
                        f"SEC denied access to every daily index in the selected range "
                        f"({date_label}, HTTP {first_exc.status_code}). "
                        "Retry later, or switch the sidebar source to `Upload .idx file` "
                        "and drag in the SEC index manually."
                    )
                    st.caption(f"Blocked URL: {first_exc.url}")
                else:
                    status.update(label="No filings found", state="error")
                    st.warning(
                        f"No EDGAR filing index found for any date in the selected range ({date_label}). "
                        "This may be a holiday or market closure."
                    )
                st.stop()

            raw_df = pd.concat(all_raw, ignore_index=True).drop_duplicates()
            complete_label = f"Daily index fetched - {len(raw_df):,} total filings"
            if skipped_dates:
                complete_label += f" ({len(skipped_dates)} holiday(s) skipped)"
            if missing_dates:
                complete_label += f" ({len(missing_dates)} day(s) missing)"
            status.update(label=complete_label, state="complete")

        if missing_dates:
            st.warning(
                "**Filings missing for " + ", ".join(f"{d:%a %b %d}" for d in missing_dates)
                + ":** the SEC hasn't published its filing list for "
                + ("this business day" if len(missing_dates) == 1 else "these business days")
                + " yet. Results below don't include them. Run again later."
            )
        if company_index_dates:
            st.caption(
                "For " + ", ".join(f"{d:%b %d}" for d in company_index_dates)
                + " the SEC published only its company-sorted list (company.idx); "
                "Ledger used it. It contains the same filings."
            )

        if skipped_dates:
            with st.expander(
                f"{len(skipped_dates)} federal holiday(s) skipped",
                expanded=False,
            ):
                st.caption(
                    "EDGAR publishes no daily index on weekends and federal holidays. "
                    "Weekends are excluded automatically; these dates are holidays."
                )
                st.write("\n".join(f"- {day:%B %d, %Y} ({day:%A})" for day in skipped_dates))

    if "form_type_normalized" not in raw_df.columns:
        raw_df["form_type_normalized"] = raw_df["form_type"].map(edgar.normalize_form_type)

    normalized_selected_forms = {edgar.normalize_form_type(form) for form in selected_forms_set}
    selected_form_df = raw_df[raw_df["form_type_normalized"].isin(normalized_selected_forms)].copy()

    filtered_df = edgar.filter_filings(raw_df, cik_set, target_forms=selected_forms_set)
    filtered_df = edgar.enrich_with_ticker(filtered_df, ticker_from_cik, index_from_cik)

    if filtered_df.empty:
        _show_zero_match_diagnostics(
            raw_df=raw_df,
            selected_form_df=selected_form_df,
            selected_forms_set=selected_forms_set,
            cik_set=cik_set,
            date_label=date_label,
            source_label=source_label,
        )
        st.caption(f"Constituent source: {constituent_source_label}")
        st.stop()

    def14a_count = (
        filtered_df["form_type_normalized"] == edgar.normalize_form_type("DEF 14A")
    ).sum()

    if def14a_count > 0:
        progress_bar = st.progress(0, text="Parsing DEF 14A filings...")

        def _def14a_progress(msg, current, total):
            pct = int(current / total * 100)
            progress_bar.progress(pct, text=f"{msg} ({current}/{total})")

        filtered_df = edgar.parse_def14a_filings(
            filtered_df,
            session,
            progress_cb=_def14a_progress,
            parsing_mode=parsing_mode,
            api_key=api_key or None,
        )
        progress_bar.empty()
        if not _mode_uses_api(parsing_mode) and "parsing_method" in filtered_df.columns:
            regex_used = (filtered_df["parsing_method"] == "regex").sum()
            st.caption(f"Meeting parsing mode: {parsing_mode}. Regex read {regex_used} filing(s).")
    else:
        filtered_df["meeting_type"] = ""
        filtered_df["meeting_date"] = ""

    filing_progress_bar = st.progress(0, text="Resolving filing links...")

    def _filing_progress(msg, current, total):
        pct = int(current / total * 100) if total else 100
        filing_progress_bar.progress(pct, text=f"{msg} ({current}/{total})")

    filtered_df = edgar.enrich_with_filing_url(
        filtered_df,
        session,
        progress_cb=_filing_progress,
    )
    filing_progress_bar.empty()

    display_df = _build_display(filtered_df)

    form_counts = filtered_df["form_type"].value_counts().to_dict()
    cols = st.columns(len(form_counts) + 1)
    cols[0].metric("Total Filings", len(filtered_df))
    for i, (form, count) in enumerate(sorted(form_counts.items()), start=1):
        cols[i].metric(form, count)

    st.divider()
    st.subheader(f"Results for {date_label}")
    st.caption(f"Daily index source: {source_label}")
    if _mode_uses_api(parsing_mode) and "date_check_kind" in filtered_df.columns:
        _show_date_review(filtered_df)
    st.dataframe(display_df, width="stretch", hide_index=True)

    if start_date == end_date:
        xlsx_filename = f"sec_filings_{start_date}.xlsx"
    else:
        xlsx_filename = f"sec_filings_{start_date}_to_{end_date}.xlsx"

    export_df = _build_export_df(filtered_df)
    xlsx_bytes = _build_excel_bytes(export_df)
    st.download_button(
        label="Export",
        data=xlsx_bytes,
        file_name=xlsx_filename,
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
