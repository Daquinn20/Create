"""
Company Report Dashboard - Streamlit Version
Imports all functions from company_report_backend.py to preserve exact functionality
"""
import streamlit as st
import os
import sys
import logging
from datetime import datetime
from typing import Dict, Any
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email.mime.text import MIMEText
from email import encoders
from io import BytesIO

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)


def _nz(v):
    """None-safe number for format specs: empty fields print as 0/N/A upstream."""
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else 0

# Word document generation
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn
from docx.oxml import OxmlElement
import os as os_module
import glob

# Cloud folders for prior analysis files (OneDrive synced)
ONEDRIVE_BASE = r"C:\Users\daqui\OneDrive\Documents\Targeted Equity Consulting Group"
EARNINGS_ANALYSIS_FOLDER = os.path.join(ONEDRIVE_BASE, "TECG Earnings Report Analysis")
ANNUAL_REPORT_FOLDER = os.path.join(ONEDRIVE_BASE, "TECG Annual Report Analysis")
PRIOR_REPORTS_FOLDER = os.path.join(ONEDRIVE_BASE, "TECG Company Report Generator")
# Legacy alias
PRIOR_ANALYSIS_FOLDER = PRIOR_REPORTS_FOLDER


def read_word_document(file_path_or_buffer) -> str:
    """
    Extract text content from a Word document.

    Args:
        file_path_or_buffer: Either a file path string or a file-like object (BytesIO)

    Returns:
        Extracted text content from the document
    """
    try:
        doc = Document(file_path_or_buffer)
        full_text = []
        for para in doc.paragraphs:
            if para.text.strip():
                full_text.append(para.text)

        # Also extract text from tables
        for table in doc.tables:
            for row in table.rows:
                row_text = [cell.text.strip() for cell in row.cells if cell.text.strip()]
                if row_text:
                    full_text.append(" | ".join(row_text))

        return "\n".join(full_text)
    except Exception as e:
        logger.error(f"Error reading Word document: {e}")
        return ""


def read_pdf_document(file_path_or_buffer, max_pages: int = 100) -> str:
    """
    Extract text content from a PDF document.

    Args:
        file_path_or_buffer: Either a file path string or a file-like object (BytesIO)
        max_pages: Maximum number of pages to read

    Returns:
        Extracted text content from the document
    """
    try:
        import pdfplumber
        import io

        # Handle file path vs buffer
        if isinstance(file_path_or_buffer, str):
            pdf_source = file_path_or_buffer
        else:
            # It's a file-like object, read its content
            pdf_source = io.BytesIO(file_path_or_buffer.read())

        full_text = []
        with pdfplumber.open(pdf_source) as pdf:
            for i, page in enumerate(pdf.pages[:max_pages]):
                text = page.extract_text()
                if text:
                    full_text.append(text)

        return "\n".join(full_text)
    except ImportError:
        logger.error("pdfplumber not installed - cannot read PDF files")
        return ""
    except Exception as e:
        logger.error(f"Error reading PDF document: {e}")
        return ""


def read_document(file_path_or_buffer) -> str:
    """
    Read a document (Word or PDF) and extract text content.

    Args:
        file_path_or_buffer: Either a file path string or a file-like object

    Returns:
        Extracted text content from the document
    """
    # Determine file type
    if isinstance(file_path_or_buffer, str):
        file_ext = file_path_or_buffer.lower()
    else:
        # File-like object - check name attribute
        file_ext = getattr(file_path_or_buffer, 'name', '').lower()

    if file_ext.endswith('.pdf'):
        return read_pdf_document(file_path_or_buffer)
    else:
        # Default to Word document
        return read_word_document(file_path_or_buffer)


def find_prior_analysis_files(symbol: str) -> dict:
    """
    Find prior analysis files (Earnings, Annual Report, Prior Reports) for a given symbol.
    Searches multiple OneDrive folders for files starting with the company symbol.

    Args:
        symbol: Stock ticker symbol

    Returns:
        Dictionary with 'earnings', 'annual_report', and 'prior_report' keys containing file paths or None
    """
    found_files = {
        "earnings": None,
        "annual_report": None,
        "prior_report": None
    }

    symbol_upper = symbol.upper()
    symbol_lower = symbol.lower()

    # Search configurations: (folder, file_type, patterns)
    # Patterns include both .docx and .pdf extensions
    search_configs = [
        # Earnings files - search in TECG Earnings Report Analysis folder
        (EARNINGS_ANALYSIS_FOLDER, "earnings", [
            f"{symbol_upper}_transcript_analysis.docx",
            f"{symbol_upper}_transcript_analysis.pdf",
            f"{symbol_upper}_Earnings*.docx",
            f"{symbol_upper}_Earnings*.pdf",
            f"{symbol_upper}_earnings*.docx",
            f"{symbol_upper}_earnings*.pdf",
            f"{symbol_upper}*transcript*.docx",
            f"{symbol_upper}*transcript*.pdf",
            f"{symbol_upper}*Earnings*.docx",
            f"{symbol_upper}*Earnings*.pdf",
            f"{symbol_upper}*earnings*.docx",
            f"{symbol_upper}*earnings*.pdf",
        ]),
        # Annual report files - search in TECG Annual Report Analysis folder
        (ANNUAL_REPORT_FOLDER, "annual_report", [
            f"{symbol_upper}_Annual_Report_Analysis.docx",
            f"{symbol_upper}_Annual_Report_Analysis.pdf",
            f"{symbol_upper}_Annual*.docx",
            f"{symbol_upper}_Annual*.pdf",
            f"{symbol_upper}_annual*.docx",
            f"{symbol_upper}_annual*.pdf",
            f"{symbol_upper}*Annual*Report*.docx",
            f"{symbol_upper}*Annual*Report*.pdf",
            f"{symbol_upper}*annual*report*.docx",
            f"{symbol_upper}*annual*report*.pdf",
            f"{symbol_upper}*10K*.docx",
            f"{symbol_upper}*10K*.pdf",
            f"{symbol_upper}*10-K*.docx",
            f"{symbol_upper}*10-K*.pdf",
            f"{symbol_upper} annual*.docx",  # Space-separated pattern
            f"{symbol_upper} annual*.pdf",
            f"{symbol_upper} Annual*.docx",
            f"{symbol_upper} Annual*.pdf",
            f"{symbol_upper} annua*.docx",   # Handle typos
            f"{symbol_upper} annua*.pdf",
            f"{symbol_upper}*.docx",         # Fallback: any file starting with symbol
            f"{symbol_upper}*.pdf",
        ]),
        # Prior generated reports - search in TECG Company Report Generator folder
        (PRIOR_REPORTS_FOLDER, "prior_report", [
            f"{symbol_upper}_Company_Report*.docx",
            f"{symbol_upper}_Company_Report*.pdf",
            f"{symbol_upper}_Report*.docx",
            f"{symbol_upper}_Report*.pdf",
            f"{symbol_upper}*Company*Report*.docx",
            f"{symbol_upper}*Company*Report*.pdf",
            f"{symbol_upper}*report*.docx",
            f"{symbol_upper}*report*.pdf",
            f"{symbol_upper}*.docx",  # Fallback: any file starting with symbol
            f"{symbol_upper}*.pdf",
        ]),
    ]

    for folder, file_type, patterns in search_configs:
        # Skip if we already found this file type
        if found_files[file_type]:
            continue

        if not os.path.exists(folder):
            logger.debug(f"Folder not found: {folder}")
            continue

        for pattern in patterns:
            search_path = os.path.join(folder, pattern)
            matches = glob.glob(search_path)
            if matches:
                # Get most recently modified file if multiple matches
                found_files[file_type] = max(matches, key=os.path.getmtime)
                logger.info(f"Found {file_type} file: {found_files[file_type]}")
                break

    return found_files


def load_prior_analysis(symbol: str, uploaded_files: dict = None) -> dict:
    """
    Load prior analysis from files (local folder or uploaded).

    Args:
        symbol: Stock ticker symbol
        uploaded_files: Dict with 'earnings', 'annual_report', and 'prior_report' uploaded file objects

    Returns:
        Dictionary with 'earnings_analysis', 'annual_report_analysis', and 'prior_report_analysis' text content
    """
    prior_analysis = {
        "earnings_analysis": "",
        "annual_report_analysis": "",
        "prior_report_analysis": "",
        "additional_context": ""
    }

    # First try uploaded files (for Streamlit Cloud)
    if uploaded_files:
        if uploaded_files.get("earnings"):
            prior_analysis["earnings_analysis"] = read_document(uploaded_files["earnings"])
            logger.info(f"Loaded earnings analysis from upload: {len(prior_analysis['earnings_analysis'])} chars")

        if uploaded_files.get("annual_report"):
            prior_analysis["annual_report_analysis"] = read_document(uploaded_files["annual_report"])
            logger.info(f"Loaded annual report analysis from upload: {len(prior_analysis['annual_report_analysis'])} chars")

        if uploaded_files.get("prior_report"):
            prior_analysis["prior_report_analysis"] = read_document(uploaded_files["prior_report"])
            logger.info(f"Loaded prior report from upload: {len(prior_analysis['prior_report_analysis'])} chars")

    # Then try local OneDrive folder files (fills in any gaps)
    local_files = find_prior_analysis_files(symbol)

    if local_files["earnings"] and not prior_analysis["earnings_analysis"]:
        prior_analysis["earnings_analysis"] = read_document(local_files["earnings"])
        logger.info(f"Loaded earnings analysis from OneDrive: {len(prior_analysis['earnings_analysis'])} chars")

    if local_files["annual_report"] and not prior_analysis["annual_report_analysis"]:
        prior_analysis["annual_report_analysis"] = read_document(local_files["annual_report"])
        logger.info(f"Loaded annual report analysis from OneDrive: {len(prior_analysis['annual_report_analysis'])} chars")

    if local_files["prior_report"] and not prior_analysis["prior_report_analysis"]:
        prior_analysis["prior_report_analysis"] = read_document(local_files["prior_report"])
        logger.info(f"Loaded prior report from OneDrive: {len(prior_analysis['prior_report_analysis'])} chars")

    return prior_analysis


# Import all functions from the Flask backend
# This preserves exact same metrics and PDF generation
from company_report_backend import (
    # API functions
    fmp_get,
    FMP_API_KEY,
    ANTHROPIC_API_KEY,
    OPENAI_API_KEY,
    # Data fetching functions
    get_business_overview,
    get_revenue_segments,
    get_competitive_advantages,
    get_key_metrics_data,
    get_valuations,
    get_risks,
    get_recent_highlights,
    get_competition,
    get_management,
    get_balance_sheet_metrics,
    get_technical_analysis,
    get_investment_thesis,
    get_competitive_analysis_ai,
    get_income_statement_analysis,
    get_balance_sheet_analysis,
    get_cash_flow_analysis,
    _overlay_sec_data,
    # PDF generation
    generate_pdf_report,
    # Multi-agent system
    SPECIALIZED_AGENTS,
    run_all_agents_parallel,
    # Premium Opus deep dive
    run_opus_deep_dive,
    _build_live_peer_metrics_context,
    _build_latest_filing_context,
    DEEP_DIVE_SUB_AGENTS,
    DEEP_DIVE_MODEL,
    # Language support
    TRANSLATIONS,
    get_translation,
)

from company_report_pptx import generate_pptx_report

# Page configuration
st.set_page_config(
    page_title="Company Report Generator",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS with black border and centered logo
st.markdown("""
<style>
    .main .block-container {
        border: 1.5px solid black;
        padding: 30px;
        border-radius: 10px;
        background-color: white;
        max-width: 1200px;
        margin: auto;
    }
    .stMetric {
        background-color: #f0f2f6;
        padding: 10px;
        border-radius: 5px;
    }
    .section-header {
        background-color: #2c2c2c;
        color: white;
        padding: 10px;
        border-radius: 5px;
        margin: 10px 0;
    }
    .logo-container {
        text-align: center;
        margin-bottom: 20px;
    }
    .logo-container img {
        max-width: 400px;
        height: auto;
    }
</style>
""", unsafe_allow_html=True)


def get_secret(key):
    """Get secret from environment or Streamlit secrets"""
    value = os.getenv(key)
    if not value:
        try:
            value = st.secrets.get(key)
        except (KeyError, AttributeError, FileNotFoundError):
            pass  # Secrets not configured
    return value

EMAIL_ADDRESS = get_secret("EMAIL_ADDRESS")
EMAIL_PASSWORD = get_secret("EMAIL_PASSWORD")


def send_report_email(pptx_buffer, word_buffer, symbol, recipient_email):
    """Send PowerPoint and Word report via email."""
    if not EMAIL_ADDRESS or not EMAIL_PASSWORD:
        return False, "Email credentials not configured"

    try:
        msg = MIMEMultipart()
        msg['From'] = EMAIL_ADDRESS
        msg['To'] = recipient_email
        msg['Subject'] = f"Company Report - {symbol} - {datetime.now().strftime('%B %d, %Y')}"

        body_text = f"""Your Company Report for {symbol} is attached.

Both PowerPoint and Word document versions are included.

Generated: {datetime.now().strftime('%B %d, %Y at %I:%M %p')}

Targeted Equity Consulting Group
"""
        msg.attach(MIMEText(body_text, 'plain'))

        date_str = datetime.now().strftime('%Y%m%d')

        pptx_buffer.seek(0)
        pptx_attachment = MIMEBase('application', 'octet-stream')
        pptx_attachment.set_payload(pptx_buffer.read())
        encoders.encode_base64(pptx_attachment)
        pptx_attachment.add_header('Content-Disposition', 'attachment',
                            filename=f"{symbol}_Company_Report_{date_str}.pptx")
        msg.attach(pptx_attachment)

        word_buffer.seek(0)
        word_attachment = MIMEBase('application', 'octet-stream')
        word_attachment.set_payload(word_buffer.read())
        encoders.encode_base64(word_attachment)
        word_attachment.add_header('Content-Disposition', 'attachment',
                            filename=f"{symbol}_Company_Report_{date_str}.docx")
        msg.attach(word_attachment)

        server = smtplib.SMTP('smtp.gmail.com', 587)
        server.starttls()
        server.login(EMAIL_ADDRESS, EMAIL_PASSWORD)
        server.sendmail(EMAIL_ADDRESS, recipient_email, msg.as_string())
        server.quit()

        return True, "Email sent successfully with PowerPoint and Word attachments!"
    except Exception as e:
        return False, f"Email error: {str(e)}"


def set_table_keep_together(table):
    """Set table to keep together on one page (prevent page breaks)."""
    for row in table.rows:
        for cell in row.cells:
            for paragraph in cell.paragraphs:
                pPr = paragraph._p.get_or_add_pPr()
                keepNext = OxmlElement('w:keepNext')
                keepLines = OxmlElement('w:keepLines')
                pPr.append(keepNext)
                pPr.append(keepLines)


def style_word_table(table, has_row_headers=True):
    """
    Apply consistent styling to Word tables:
    - White background throughout
    - Black text throughout
    - Bold only on header row (row 0)
    - Row headers: white background, black text (not bold)
    """
    # Style header row (first row) - make text bold
    if table.rows:
        header_row = table.rows[0]
        for cell in header_row.cells:
            # Make text bold
            for paragraph in cell.paragraphs:
                for run in paragraph.runs:
                    run.bold = True


def strip_markdown(text: str) -> str:
    """Remove markdown formatting (##, ###, **bold**, *italic*) from text for Word documents"""
    import re
    if not text:
        return text
    # Remove markdown headers ### and ## (keep text only)
    text = re.sub(r'^###\s*(.+?)$', r'\1', text, flags=re.MULTILINE)
    text = re.sub(r'^##\s*(.+?)$', r'\1', text, flags=re.MULTILINE)
    # Remove markdown bold **text** -> text
    text = re.sub(r'\*\*(.+?)\*\*', r'\1', text)
    # Remove markdown italic *text* -> text
    text = re.sub(r'\*(.+?)\*', r'\1', text)
    return text


def _add_md_to_word(doc, md_text: str, body_size: int = 10):
    """Render a markdown blob into a python-docx document: ##/### headings, pipe
    tables, **bold**, *italic*, bullets, numbered lists."""
    import re as _re
    if not md_text:
        return

    NAVY = RGBColor(0x0B, 0x2A, 0x4A)
    INK = RGBColor(0x1A, 0x1A, 0x1A)

    def _add_inline(paragraph, text: str):
        # Split text into bold/italic/code segments
        i = 0
        # We process bold (**...**), italic (*...*), then plain
        # Use a simple state-machine via regex tokenizer
        pattern = _re.compile(r'(\*\*[^*]+\*\*|`[^`]+`|\*[^*\n]+\*)')
        pos = 0
        for m in pattern.finditer(text):
            if m.start() > pos:
                run = paragraph.add_run(text[pos:m.start()])
                run.font.size = Pt(body_size)
                run.font.color.rgb = INK
            tok = m.group(0)
            if tok.startswith('**') and tok.endswith('**'):
                run = paragraph.add_run(tok[2:-2]); run.bold = True
            elif tok.startswith('`') and tok.endswith('`'):
                run = paragraph.add_run(tok[1:-1]); run.font.name = 'Consolas'
            elif tok.startswith('*') and tok.endswith('*'):
                run = paragraph.add_run(tok[1:-1]); run.italic = True
            run.font.size = Pt(body_size); run.font.color.rgb = INK
            pos = m.end()
        if pos < len(text):
            run = paragraph.add_run(text[pos:])
            run.font.size = Pt(body_size); run.font.color.rgb = INK

    def _is_separator_row(s: str) -> bool:
        s = s.strip().strip('|').strip()
        if not s:
            return False
        cells = [c.strip() for c in s.split('|')]
        return all(_re.match(r'^:?-{3,}:?$', c) for c in cells if c)

    def _parse_row(s: str):
        s = s.strip()
        if s.startswith('|'): s = s[1:]
        if s.endswith('|'): s = s[:-1]
        return [c.strip() for c in s.split('|')]

    lines = md_text.replace('\r\n', '\n').replace('\r', '\n').split('\n')
    i = 0
    while i < len(lines):
        raw = lines[i]
        s = raw.strip()

        # Table detection
        if (s.count('|') >= 2 and i + 1 < len(lines) and _is_separator_row(lines[i + 1])):
            header = _parse_row(s)
            rows = [header]
            j = i + 2
            while j < len(lines) and lines[j].strip().count('|') >= 2:
                rows.append(_parse_row(lines[j])); j += 1
            width = max(len(r) for r in rows)
            rows = [r + [''] * (width - len(r)) for r in rows]
            tbl = doc.add_table(rows=len(rows), cols=width)
            tbl.style = 'Light Grid Accent 1'
            for ri, r in enumerate(rows):
                for ci, cell_text in enumerate(r):
                    cell = tbl.rows[ri].cells[ci]
                    cell.text = ''
                    p = cell.paragraphs[0]
                    if ri == 0:
                        run = p.add_run(cell_text)
                        run.bold = True
                        run.font.size = Pt(9)
                        run.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
                        from docx.oxml.ns import qn as _qn
                        from docx.oxml import OxmlElement as _OE
                        tcPr = cell._tc.get_or_add_tcPr()
                        shd = _OE('w:shd'); shd.set(_qn('w:fill'), '0B2A4A')
                        tcPr.append(shd)
                    else:
                        _add_inline(p, cell_text)
            doc.add_paragraph()
            i = j
            continue

        if not s:
            i += 1
            continue

        if s.startswith('## '):
            h = doc.add_paragraph()
            run = h.add_run(s[3:].strip())
            run.bold = True; run.font.size = Pt(13); run.font.color.rgb = NAVY
            i += 1; continue
        if s.startswith('### '):
            h = doc.add_paragraph()
            run = h.add_run(s[4:].strip())
            run.bold = True; run.font.size = Pt(11); run.font.color.rgb = NAVY
            i += 1; continue
        if s.startswith('# '):
            h = doc.add_paragraph()
            run = h.add_run(s[2:].strip())
            run.bold = True; run.font.size = Pt(14); run.font.color.rgb = NAVY
            i += 1; continue

        if s.startswith(('- ', '* ', '+ ')):
            p = doc.add_paragraph(style='List Bullet')
            _add_inline(p, s[2:].strip())
            i += 1; continue
        m = _re.match(r'^\d+\.\s+(.*)', s)
        if m:
            p = doc.add_paragraph(style='List Number')
            _add_inline(p, m.group(1))
            i += 1; continue

        if _re.match(r'^[-_*]{3,}$', s):
            i += 1; continue

        # Plain paragraph — accumulate consecutive non-blank lines
        para_lines = [s]
        i += 1
        while i < len(lines) and lines[i].strip() and not lines[i].lstrip().startswith(('#', '-', '*', '+', '|')):
            para_lines.append(lines[i].strip())
            i += 1
        p = doc.add_paragraph()
        _add_inline(p, ' '.join(para_lines))


def _add_deep_dive_word_section(doc, deep_dive: Dict[str, Any]):
    """Add the Strategic Deep Dive section to the Word document."""
    if not deep_dive or deep_dive.get('status') in (None, 'skipped'):
        return

    doc.add_page_break()

    NAVY = RGBColor(0x0B, 0x2A, 0x4A)
    GOLD = RGBColor(0xC4, 0x9A, 0x2C)
    MUTED = RGBColor(0x5B, 0x65, 0x73)

    h = doc.add_paragraph()
    r = h.add_run("Strategic Deep Dive")
    r.bold = True; r.font.size = Pt(18); r.font.color.rgb = NAVY

    sub = doc.add_paragraph()
    sr = sub.add_run(f"Premium multi-agent analysis · {deep_dive.get('model', 'Claude Opus')}")
    sr.italic = True; sr.font.size = Pt(10); sr.font.color.rgb = GOLD

    used = deep_dive.get('sources_used', {}) or {}
    bits = []
    if used.get('earnings'): bits.append("Earnings analysis")
    if used.get('annual_report'): bits.append("Annual report analysis")
    if used.get('prior_report'): bits.append("Prior company report")
    if used.get('additional'): bits.append("Additional research")
    if used.get('user_notes'): bits.append("Analyst notes")
    if bits:
        src = doc.add_paragraph()
        sr2 = src.add_run("Sources incorporated: " + " · ".join(bits))
        sr2.italic = True; sr2.font.size = Pt(9); sr2.font.color.rgb = MUTED

    doc.add_paragraph()

    synth = deep_dive.get('synthesis', {}) or {}
    if synth.get('status') == 'success' and synth.get('analysis'):
        _add_md_to_word(doc, synth.get('analysis'))
    elif deep_dive.get('status') == 'error':
        p = doc.add_paragraph()
        run = p.add_run("Deep-dive synthesis failed. Sub-agent memos follow.")
        run.italic = True; run.font.color.rgb = RGBColor(0xC6, 0x28, 0x28)

    # Sub-agent appendix
    subagents = deep_dive.get('subagents', {}) or {}
    if subagents:
        doc.add_page_break()
        h2 = doc.add_paragraph()
        r2 = h2.add_run("Deep Dive — Sub-Agent Memos")
        r2.bold = True; r2.font.size = Pt(16); r2.font.color.rgb = NAVY

        for aid, sa in subagents.items():
            if sa.get('status') != 'success':
                continue
            ah = doc.add_paragraph()
            ar = ah.add_run(f"{sa.get('emoji','')}  {sa.get('name', aid)}")
            ar.bold = True; ar.font.size = Pt(13); ar.font.color.rgb = NAVY
            _add_md_to_word(doc, sa.get('analysis', ''))
            doc.add_paragraph()

    usage = deep_dive.get('token_usage', {}) or {}
    if usage.get('input') or usage.get('output'):
        u = doc.add_paragraph()
        ur = u.add_run(
            f"Deep-dive token usage: {_nz(usage.get('input', 0)):,} input / "
            f"{_nz(usage.get('output', 0)):,} output ({deep_dive.get('model', '')})"
        )
        ur.italic = True; ur.font.size = Pt(8); ur.font.color.rgb = MUTED


def generate_word_report(report_data: Dict[str, Any], language: str = "en") -> BytesIO:
    """Generate Word document report matching PDF format."""
    doc = Document()

    # Helper function for translations
    def t(key: str) -> str:
        return get_translation(key, language)

    symbol = report_data.get('symbol', 'N/A')
    overview = report_data.get('business_overview', {})

    # Add company logo if it exists (1.3x size = 3.9 inches)
    logo_path = 'company_logo.png'
    if os_module.path.exists(logo_path):
        try:
            logo_para = doc.add_paragraph()
            logo_para.alignment = WD_ALIGN_PARAGRAPH.CENTER
            run = logo_para.add_run()
            run.add_picture(logo_path, width=Inches(3.9))
        except (IOError, OSError, ValueError) as e:
            logger.warning(f"Could not add logo to Word document: {e}")

    # Title
    title = doc.add_heading(f"{overview.get('company_name', symbol)} ({symbol})", level=0)
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER

    # Generated date
    date_para = doc.add_paragraph(f"{t('generated')}: {datetime.now().strftime('%B %d, %Y at %I:%M %p')}")
    date_para.alignment = WD_ALIGN_PARAGRAPH.CENTER

    doc.add_paragraph()

    # === STRATEGIC DEEP DIVE (Opus 4.7) — appears right after the cover ===
    try:
        _add_deep_dive_word_section(doc, report_data.get("deep_dive", {}))
    except Exception as _dd_err:
        logger.error(f"Deep dive Word render failed: {_dd_err}")

    # Section 1: Company Details
    company_name = overview.get('company_name', symbol)
    doc.add_heading(f"{t('section_1')} — {company_name} ({symbol})", level=1)

    # Add date line
    date_para = doc.add_paragraph(f"{t('as_of')} {datetime.now().strftime('%B %d, %Y')}")
    date_para.runs[0].font.size = Pt(9)
    date_para.runs[0].font.color.rgb = RGBColor(102, 102, 102)

    def fmt_num(val):
        if val is None or val == 0:
            return "N/A"
        if abs(val) >= 1e12:
            return f"${val/1e12:.2f}T"
        if abs(val) >= 1e9:
            return f"${val/1e9:.2f}B"
        elif abs(val) >= 1e6:
            return f"${val/1e6:.2f}M"
        return f"${val:,.0f}"

    # Format values
    price = f"${_nz(overview.get('price', 0)):.2f}" if overview.get('price') else "N/A"
    market_cap = fmt_num(overview.get('market_cap', 0))
    high_52 = f"${_nz(overview.get('week_52_high')):.2f}" if isinstance(overview.get('week_52_high'), (int, float)) else "N/A"
    low_52 = f"${_nz(overview.get('week_52_low')):.2f}" if isinstance(overview.get('week_52_low'), (int, float)) else "N/A"
    beta = overview.get('beta')
    beta_str = f"{beta:.2f}" if isinstance(beta, (int, float)) and beta else "N/A"
    employees = overview.get('employees')
    # Handle int, float, or string
    if isinstance(employees, int):
        employees_str = f"{employees:,}"
    elif isinstance(employees, float):
        employees_str = f"{int(employees):,}"
    elif isinstance(employees, str) and employees.isdigit():
        employees_str = f"{int(employees):,}"
    else:
        employees_str = str(employees) if employees and employees != "N/A" else "N/A"

    # Format enterprise value with T for trillions
    ev = overview.get('enterprise_value', 0)
    if ev and ev > 0:
        if ev >= 1e12:
            ev_str = f"${ev/1e12:.2f}T"
        elif ev >= 1e9:
            ev_str = f"${ev/1e9:.2f}B"
        elif ev >= 1e6:
            ev_str = f"${ev/1e6:.2f}M"
        else:
            ev_str = f"${ev:,.0f}"
    else:
        ev_str = "N/A"

    # Format dividend yield
    div_yield = overview.get('dividend_yield', 0)
    div_yield_str = f"{div_yield:.2f}%" if isinstance(div_yield, (int, float)) and div_yield else "N/A"

    headquarters = overview.get('headquarters', 'N/A')

    # 6-column table layout
    details_table = doc.add_table(rows=3, cols=6)
    details_table.style = 'Table Grid'

    # Row 1: Headers
    headers = [t('ticker'), t('price'), t('market_cap'), t('enterprise_value'), t('52w_high'), t('52w_low')]
    for i, header in enumerate(headers):
        details_table.rows[0].cells[i].text = header

    # Row 2: Values
    values_row1 = [symbol, price, market_cap, ev_str, high_52, low_52]
    for i, value in enumerate(values_row1):
        details_table.rows[1].cells[i].text = str(value)

    # Row 3: Second set of headers
    headers2 = [t('sector'), t('industry'), t('headquarters'), t('employees'), t('beta'), t('div_yield')]
    for i, header in enumerate(headers2):
        details_table.rows[2].cells[i].text = header

    set_table_keep_together(details_table)
    style_word_table(details_table, has_row_headers=False)

    # Second table for profile values
    profile_table = doc.add_table(rows=1, cols=6)
    profile_table.style = 'Table Grid'
    values_row2 = [
        str(overview.get('sector', 'N/A')),
        str(overview.get('industry', 'N/A')),
        str(headquarters),
        employees_str,
        beta_str,
        div_yield_str
    ]
    for i, value in enumerate(values_row2):
        profile_table.rows[0].cells[i].text = value
    set_table_keep_together(profile_table)
    style_word_table(profile_table, has_row_headers=False)

    doc.add_paragraph()

    # Section 2: Business Overview
    doc.add_heading(t("section_2"), level=1)
    description = overview.get('description', 'No description available')

    if description and description != 'No description available':
        import re
        # Split by markdown headers (## SECTION NAME)
        # First, ensure headers have paragraph breaks before them
        description = re.sub(r'\n(##\s)', r'\n\n\1', description)
        paragraphs = description.split('\n\n')

        for para in paragraphs:
            para = para.strip()
            if para:
                # Check if it's a section header (starts with ##)
                if para.startswith('##'):
                    # Remove ## and make it a subheading
                    header_text = para.lstrip('#').strip()
                    doc.add_heading(header_text, level=2)
                else:
                    # Regular paragraph - strip remaining markdown
                    doc.add_paragraph(strip_markdown(para))
    else:
        doc.add_paragraph("No description available")

    # Section 3: Competitive Landscape
    doc.add_heading(t("section_3"), level=1)

    # Competitive analysis details
    competitive_analysis = report_data.get('competitive_analysis', {})

    # Key Competitors Table
    key_competitors = competitive_analysis.get('key_competitors', [])
    if key_competitors:
        doc.add_paragraph("Key Competitors:", style='Heading 2')
        comp_table = doc.add_table(rows=len(key_competitors[:5]) + 1, cols=4)
        comp_table.style = 'Table Grid'

        headers = ["Competitor", "Ticker", "Competitive Threat", "Their Strength"]
        for i, h in enumerate(headers):
            comp_table.rows[0].cells[i].text = h

        for row_idx, comp in enumerate(key_competitors[:5], 1):
            comp_table.rows[row_idx].cells[0].text = comp.get('name', 'N/A')
            comp_table.rows[row_idx].cells[1].text = comp.get('ticker', 'N/A')
            comp_table.rows[row_idx].cells[2].text = comp.get('threat', 'N/A')[:80]
            comp_table.rows[row_idx].cells[3].text = comp.get('strength', 'N/A')[:80]

        style_word_table(comp_table, has_row_headers=True)
        doc.add_paragraph()

    # Emerging Competitors Table
    emerging_competitors = competitive_analysis.get('emerging_competitors', [])
    if emerging_competitors:
        doc.add_paragraph("Emerging Competitors:", style='Heading 2')
        emerg_table = doc.add_table(rows=len(emerging_competitors[:3]) + 1, cols=3)
        emerg_table.style = 'Table Grid'

        headers = ["Competitor", "Threat Level", "Disruption Potential"]
        for i, h in enumerate(headers):
            emerg_table.rows[0].cells[i].text = h

        for row_idx, emerg in enumerate(emerging_competitors[:3], 1):
            emerg_table.rows[row_idx].cells[0].text = emerg.get('name', 'N/A')
            emerg_table.rows[row_idx].cells[1].text = emerg.get('threat', 'N/A')[:100]
            emerg_table.rows[row_idx].cells[2].text = emerg.get('disruption', 'N/A')[:100]

        style_word_table(emerg_table, has_row_headers=True)
        doc.add_paragraph()

    # Competitive Advantages list
    advantages = report_data.get('competitive_advantages', [])
    if not advantages:
        advantages = competitive_analysis.get('competitive_advantages', [])
    if advantages:
        doc.add_paragraph("Competitive Advantages:", style='Heading 2')
        for i, adv in enumerate(advantages[:5], 1):
            doc.add_paragraph(f"{i}. {strip_markdown(adv)}")

    # Moat Analysis
    moat = competitive_analysis.get('moat_analysis', '')
    if moat and len(moat) > 10:
        doc.add_paragraph("Moat Analysis:", style='Heading 2')
        doc.add_paragraph(strip_markdown(moat[:1000]))

    # Market Dynamics
    dynamics = competitive_analysis.get('market_dynamics', '')
    if dynamics and len(dynamics) > 10:
        doc.add_paragraph("Market Dynamics:", style='Heading 2')
        doc.add_paragraph(strip_markdown(dynamics[:1000]))

    # Section 4: Risks and Red Flags
    doc.add_heading(t("section_4"), level=1)
    risks = report_data.get('risks', {})

    company_specific = risks.get('company_specific', [])
    if company_specific:
        doc.add_paragraph("A) Company Red Flags", style='Heading 2')
        for i, risk in enumerate(company_specific[:8], 1):
            doc.add_paragraph(f"{i}. {strip_markdown(risk)}")

    general = risks.get('general', [])
    if general:
        doc.add_paragraph("B) General Risks", style='Heading 2')
        for i, risk in enumerate(general[:8], 1):
            doc.add_paragraph(f"{i}. {strip_markdown(risk)}")

    # Section 5: Revenue and Margins
    doc.add_heading(t("section_5"), level=1)
    revenue_data = report_data.get('revenue_data', {})

    # Historical Revenue & Margins Table (10 years + estimates)
    historical_margins = revenue_data.get('historical_margins', [])
    estimates = revenue_data.get('estimates', {})
    if historical_margins:
        doc.add_paragraph("Revenue & Margins - 8 Year History + Estimates", style='Heading 2')

        # Reverse for chronological order (oldest first, newest last, then estimates)
        hist_data = list(reversed(historical_margins[:8]))

        # Build table with periods as columns
        periods = [m.get('period', 'N/A') for m in hist_data]

        # Add estimate periods (future years at end)
        est1 = estimates.get('year_1', {})
        est2 = estimates.get('year_2', {})
        if est1:
            periods.append(est1.get('period', '+1Y'))
        if est2:
            periods.append(est2.get('period', '+2Y'))

        num_cols = len(periods) + 1  # +1 for Metric column

        # Helper function to format revenue
        def format_rev(rev):
            if rev is None or rev == 0:
                return "N/A"
            if rev >= 1e9:
                return f"${rev/1e9:.1f}B"
            elif rev >= 1e6:
                return f"${rev/1e6:.0f}M"
            else:
                return f"${rev:,.0f}"

        margin_table = doc.add_table(rows=5, cols=num_cols)  # 5 rows: header + revenue + 3 margins
        margin_table.style = 'Table Grid'

        # Header row
        margin_table.rows[0].cells[0].text = "Metric"
        for i, period in enumerate(periods):
            margin_table.rows[0].cells[i + 1].text = str(period)

        # Revenue row
        margin_table.rows[1].cells[0].text = "Revenue"
        for i, m in enumerate(hist_data):
            margin_table.rows[1].cells[i + 1].text = format_rev(m.get('revenue', 0))
        col_offset = len(hist_data)
        if est1:
            margin_table.rows[1].cells[col_offset + 1].text = format_rev(est1.get('revenue'))
            col_offset += 1
        if est2:
            margin_table.rows[1].cells[col_offset + 1].text = format_rev(est2.get('revenue'))

        # Gross Margin row
        margin_table.rows[2].cells[0].text = "Gross Margin"
        for i, m in enumerate(hist_data):
            margin_table.rows[2].cells[i + 1].text = f"{_nz(m.get('gross_margin', 0)):.1f}%"
        col_offset = len(hist_data)
        if est1:
            gm1 = est1.get('gross_margin')
            margin_table.rows[2].cells[col_offset + 1].text = f"{gm1:.1f}%" if gm1 else "N/A"
            col_offset += 1
        if est2:
            gm2 = est2.get('gross_margin')
            margin_table.rows[2].cells[col_offset + 1].text = f"{gm2:.1f}%" if gm2 else "N/A"

        # Operating Margin row
        margin_table.rows[3].cells[0].text = "Op. Margin"
        for i, m in enumerate(hist_data):
            margin_table.rows[3].cells[i + 1].text = f"{_nz(m.get('operating_margin', 0)):.1f}%"
        col_offset = len(hist_data)
        if est1:
            om1 = est1.get('operating_margin')
            margin_table.rows[3].cells[col_offset + 1].text = f"{om1:.1f}%" if om1 else "N/A"
            col_offset += 1
        if est2:
            om2 = est2.get('operating_margin')
            margin_table.rows[3].cells[col_offset + 1].text = f"{om2:.1f}%" if om2 else "N/A"

        # Net Margin row
        margin_table.rows[4].cells[0].text = "Net Margin"
        for i, m in enumerate(hist_data):
            margin_table.rows[4].cells[i + 1].text = f"{_nz(m.get('net_margin', 0)):.1f}%"
        col_offset = len(hist_data)
        if est1:
            nm1 = est1.get('net_margin')
            margin_table.rows[4].cells[col_offset + 1].text = f"{nm1:.1f}%" if nm1 else "N/A"
            col_offset += 1
        if est2:
            nm2 = est2.get('net_margin')
            margin_table.rows[4].cells[col_offset + 1].text = f"{nm2:.1f}%" if nm2 else "N/A"

        set_table_keep_together(margin_table)
        style_word_table(margin_table, has_row_headers=True)
        doc.add_paragraph()
    else:
        # Fallback to simple margins
        margins = revenue_data.get('margins', {})
        if margins:
            doc.add_paragraph(f"Gross Margin: {_nz(margins.get('gross_margin', 0)):.2f}%")
            doc.add_paragraph(f"Operating Margin: {_nz(margins.get('operating_margin', 0)):.2f}%")
            doc.add_paragraph(f"Net Margin: {_nz(margins.get('net_margin', 0)):.2f}%")

    # Segments table
    segments = revenue_data.get('segments', [])
    if segments:
        doc.add_paragraph("Segments", style='Heading 2')
        total_rev = sum(s.get('revenue', 0) or 0 for s in segments)

        seg_table = doc.add_table(rows=1, cols=3)
        seg_table.style = 'Table Grid'
        seg_table.rows[0].cells[0].text = "Segment"
        seg_table.rows[0].cells[1].text = "Revenue"
        seg_table.rows[0].cells[2].text = "% of Total"

        for seg in segments[:10]:
            name = seg.get('name', 'N/A')
            revenue = seg.get('revenue', 0)
            if revenue and revenue > 0:
                pct = (revenue / total_rev * 100) if total_rev > 0 else 0
                row = seg_table.add_row()
                row.cells[0].text = name
                row.cells[1].text = fmt_num(revenue)
                row.cells[2].text = f"{pct:.1f}%"

        set_table_keep_together(seg_table)
        style_word_table(seg_table, has_row_headers=True)

    # Section 6: Highlights from Recent Quarters
    doc.add_heading(t("section_6"), level=1)
    highlights_data = report_data.get('recent_highlights', {})

    # Handle both old list format and new dict format
    if isinstance(highlights_data, dict):
        quarterly_data = highlights_data.get('quarterly_data', [])
        qoq_commentary = highlights_data.get('qoq_commentary', {"positive": [], "negative": []})
    else:
        quarterly_data = []
        qoq_commentary = {"positive": [], "negative": []}

    if quarterly_data:
        # Build quarterly metrics table
        metrics = [
            ('Revenue', 'revenue', 'B'),
            ('Gross Margin', 'gross_margin', '%'),
            ('Op. Income', 'operating_income', 'B'),
            ('Op. Margin', 'operating_margin', '%'),
            ('Net Income', 'net_income', 'B'),
            ('EPS', 'eps', '$'),
            ('Op. Cash Flow', 'operating_cash_flow', 'B'),
        ]

        # Check for unique company-specific data availability
        has_deferred_revenue = any(q.get('deferred_revenue', 0) > 0 for q in quarterly_data)
        has_eps_surprise = any(q.get('eps_surprise') is not None for q in quarterly_data)

        # Add unique metrics if available
        if has_deferred_revenue:
            metrics.append(('Deferred Revenue', 'deferred_revenue', 'B'))
        if has_eps_surprise:
            metrics.append(('EPS Surprise', 'eps_surprise', 'surprise'))

        num_cols = 1 + len(quarterly_data)
        highlights_table = doc.add_table(rows=len(metrics) + 1, cols=num_cols)
        highlights_table.style = 'Table Grid'

        # Header row
        highlights_table.rows[0].cells[0].text = 'Metric'
        for j, q in enumerate(quarterly_data):
            highlights_table.rows[0].cells[j + 1].text = q.get('quarter', '')

        # Data rows
        for i, (metric_name, metric_key, fmt_type) in enumerate(metrics):
            row = highlights_table.rows[i + 1]
            row.cells[0].text = metric_name
            for j, q in enumerate(quarterly_data):
                val = q.get(metric_key, 0) if metric_key != 'eps_surprise' else q.get(metric_key)
                if fmt_type == 'B':
                    row.cells[j + 1].text = f"${val/1e9:.2f}B" if val else 'N/A'
                elif fmt_type == '%':
                    row.cells[j + 1].text = f"{val:.1f}%" if val else 'N/A'
                elif fmt_type == '$':
                    row.cells[j + 1].text = f"${val:.2f}" if val else 'N/A'
                elif fmt_type == 'surprise':
                    row.cells[j + 1].text = f"{val:+.1f}%" if val is not None else 'N/A'
        set_table_keep_together(highlights_table)
        style_word_table(highlights_table, has_row_headers=True)

        doc.add_paragraph()

        # QoQ Commentary
        doc.add_paragraph("Quarter-over-Quarter Changes", style='Heading 3')

        positive = qoq_commentary.get('positive', [])
        negative = qoq_commentary.get('negative', [])

        if positive:
            doc.add_paragraph("Positive Trends:", style='Heading 4')
            for change in positive[:4]:
                doc.add_paragraph(f"• {strip_markdown(change)}", style='List Bullet')

        if negative:
            doc.add_paragraph("Areas of Concern:", style='Heading 4')
            for change in negative[:4]:
                doc.add_paragraph(f"• {strip_markdown(change)}", style='List Bullet')

    # Key Business Drivers (AI-extracted, company-specific KPIs)
    key_drivers = highlights_data.get('key_drivers', []) if isinstance(highlights_data, dict) else []
    if key_drivers:
        doc.add_paragraph("Key Business Drivers", style='Heading 3')
        doc.add_paragraph("AI-identified metrics most important to this company", style='Caption')

        # Create drivers table
        drivers_table = doc.add_table(rows=1, cols=4)
        drivers_table.style = 'Table Grid'
        hdr_cells = drivers_table.rows[0].cells
        hdr_cells[0].text = 'Metric'
        hdr_cells[1].text = 'Value'
        hdr_cells[2].text = 'Change'
        hdr_cells[3].text = 'Insight'

        # Bold header row
        for cell in hdr_cells:
            for paragraph in cell.paragraphs:
                for run in paragraph.runs:
                    run.bold = True

        # Add driver data rows
        for driver in key_drivers[:5]:
            row_cells = drivers_table.add_row().cells
            row_cells[0].text = driver.get('name', '')
            row_cells[1].text = driver.get('value', '')
            row_cells[2].text = driver.get('change', '')
            insight = driver.get('insight', '')
            row_cells[3].text = insight[:60] + '...' if len(insight) > 60 else insight

        set_table_keep_together(drivers_table)
        style_word_table(drivers_table, has_row_headers=True)

    doc.add_paragraph()

    # Section 7: Key Metrics
    doc.add_heading(t("section_7"), level=1)
    metrics = report_data.get('key_metrics', {})

    def fmt_pct(val):
        if val is None or (isinstance(val, (int, float)) and val == 0):
            return 'N/A'
        return f"{val:.1f}%"

    metrics_table = doc.add_table(rows=5, cols=6)
    metrics_table.style = 'Table Grid'

    headers = ["Metric", "5 Year Avg", "3 Yr Avg", "TTM", "Est 1 Yr", "Est 2 Yr"]
    for i, h in enumerate(headers):
        metrics_table.rows[0].cells[i].text = h

    metric_rows = [
        ("Revenue Growth", 'revenue_growth_5yr', 'revenue_growth_3yr', 'revenue_growth_ttm', 'revenue_growth_est_1yr', 'revenue_growth_est_2yr'),
        ("Gross Margin", 'gross_margin_5yr', 'gross_margin_3yr', None, 'gross_margin_est_1yr', 'gross_margin_est_2yr'),
        ("Operating Margin", 'operating_margin_5yr', 'operating_margin_3yr', None, 'operating_margin_est_1yr', 'operating_margin_est_2yr'),
        ("Net Margin", 'net_income_margin_5yr', 'net_income_margin_3yr', None, 'net_income_margin_est_1yr', 'net_income_margin_est_2yr'),
    ]

    for row_idx, (label, *keys) in enumerate(metric_rows, 1):
        metrics_table.rows[row_idx].cells[0].text = label
        for col_idx, key in enumerate(keys, 1):
            if key is None:
                val = metrics.get('gross_margin', 0) * 100 if 'Gross' in label else metrics.get('operating_margin', 0) * 100 if 'Operating' in label else metrics.get('net_margin', 0) * 100
            else:
                val = metrics.get(key)
            metrics_table.rows[row_idx].cells[col_idx].text = fmt_pct(val)
    set_table_keep_together(metrics_table)
    style_word_table(metrics_table, has_row_headers=True)

    doc.add_paragraph()

    # Section 8: Valuations - dates as columns, metrics as rows
    doc.add_heading(t("section_8"), level=1)
    valuations = report_data.get('valuations', {})
    current_val = valuations.get('current', valuations)
    historical = valuations.get('historical', [])
    forward_estimates = valuations.get('forward_estimates', {})

    # Sort historical by year ascending (chronological)
    sorted_historical = sorted(historical, key=lambda x: x.get('year', ''))

    # Sort forward estimates by year (nearest first)
    sorted_forward = sorted(forward_estimates.values(), key=lambda x: x.get('year', ''))[:2]

    # Define metrics: (display_name, key, forward_key)
    val_metrics = [
        ('P/E', 'pe_ratio', 'forward_pe'),
        ('EV/EBITDA', 'ev_to_ebitda', 'forward_ev_ebitda'),
        ('P/S', 'price_to_sales', 'forward_ps'),
        ('P/B', 'price_to_book', 'forward_pb'),
        ('Price/FCF', 'price_to_fcf', 'forward_price_fcf'),
        ('PEG Ratio', 'peg_ratio', None),
        ('Div Yld', 'dividend_yield', None)
    ]

    # Build table: header row + metric rows
    num_cols = 1 + len(sorted_historical) + 1 + len(sorted_forward)  # Metric + historical + TTM + forward
    val_table = doc.add_table(rows=len(val_metrics) + 1, cols=num_cols)
    val_table.style = 'Table Grid'

    # Header row: Metric | historical years | TTM | forward estimates
    val_table.rows[0].cells[0].text = 'Metric'
    col_idx = 1
    for h in sorted_historical:
        val_table.rows[0].cells[col_idx].text = h.get('year', '')
        col_idx += 1
    val_table.rows[0].cells[col_idx].text = 'TTM'
    col_idx += 1
    for fwd in sorted_forward:
        val_table.rows[0].cells[col_idx].text = f"FY{fwd.get('year', '')}E"
        col_idx += 1

    # Data rows
    for i, (metric_name, metric_key, forward_key) in enumerate(val_metrics):
        row = val_table.rows[i + 1]
        row.cells[0].text = metric_name
        col_idx = 1
        # Historical values (chronological)
        for h in sorted_historical:
            val = h.get(metric_key, 0)
            if metric_key == 'dividend_yield' and val:
                row.cells[col_idx].text = f"{val * 100:.2f}%" if val < 1 else f"{val:.2f}%"
            else:
                row.cells[col_idx].text = f"{val:.2f}" if val else 'N/A'
            col_idx += 1
        # TTM value
        ttm_val = current_val.get(metric_key, 0)
        if metric_key == 'dividend_yield' and ttm_val:
            row.cells[col_idx].text = f"{ttm_val * 100:.2f}%" if ttm_val < 1 else f"{ttm_val:.2f}%"
        else:
            row.cells[col_idx].text = f"{ttm_val:.2f}" if ttm_val else 'N/A'
        col_idx += 1
        # Forward estimates
        for fwd in sorted_forward:
            if forward_key:
                fwd_val = fwd.get(forward_key, 0)
                row.cells[col_idx].text = f"{fwd_val:.2f}" if fwd_val else 'N/A'
            else:
                row.cells[col_idx].text = 'N/A'
            col_idx += 1
    set_table_keep_together(val_table)
    style_word_table(val_table, has_row_headers=True)

    doc.add_paragraph()

    # Section 9: Balance Sheet
    doc.add_heading(t("section_9"), level=1)
    balance = report_data.get('balance_sheet_metrics', {})
    current_bs = balance.get('current', {})
    if current_bs:
        doc.add_paragraph("Balance Sheet Summary", style='Heading 3')
        bs_table = doc.add_table(rows=7, cols=2)
        bs_table.style = 'Table Grid'
        bs_items = [
            ("Total Assets", fmt_num(current_bs.get('total_assets'))),
            ("Total Liabilities", fmt_num(current_bs.get('total_liabilities'))),
            ("Total Equity", fmt_num(current_bs.get('total_equity'))),
            ("Cash & Equivalents", fmt_num(current_bs.get('cash_and_equivalents'))),
            ("Total Debt", fmt_num(current_bs.get('total_debt'))),
            ("Net Debt", fmt_num(current_bs.get('net_debt'))),
            ("Working Capital", fmt_num(current_bs.get('working_capital'))),
        ]
        for i, (label, value) in enumerate(bs_items):
            bs_table.rows[i].cells[0].text = label
            bs_table.rows[i].cells[1].text = str(value)
        set_table_keep_together(bs_table)
        style_word_table(bs_table, has_row_headers=True)

    # Liquidity Ratios (10-Year History) - dates as columns, metrics as rows
    liq_hist = balance.get('liquidity_ratios_historical', [])
    liquidity_ratios = balance.get('liquidity_ratios', {})
    if liq_hist:
        doc.add_paragraph()
        doc.add_paragraph("Liquidity Ratios (10-Year History)", style='Heading 3')

        sorted_liq = sorted(liq_hist, key=lambda x: x.get('year', ''), reverse=True)
        liq_metrics = [
            ('Current Ratio', 'current_ratio', '.2f'),
            ('Quick Ratio', 'quick_ratio', '.2f'),
            ('Cash Ratio', 'cash_ratio', '.2f'),
            ('DSO', 'days_sales_outstanding', '.0f'),
            ('DIO', 'days_inventory_outstanding', '.0f'),
            ('DPO', 'days_payables_outstanding', '.0f'),
            ('Cash Conv. Cycle', 'cash_conversion_cycle', '.0f')
        ]

        num_cols = 2 + len(sorted_liq)
        liq_table = doc.add_table(rows=len(liq_metrics) + 1, cols=num_cols)
        liq_table.style = 'Table Grid'

        # Header row
        liq_table.rows[0].cells[0].text = 'Metric'
        liq_table.rows[0].cells[1].text = 'TTM'
        for j, h in enumerate(sorted_liq):
            liq_table.rows[0].cells[j + 2].text = h.get('year', '')

        # Data rows
        for i, (metric_name, metric_key, fmt) in enumerate(liq_metrics):
            row = liq_table.rows[i + 1]
            row.cells[0].text = metric_name
            ttm_val = liquidity_ratios.get(metric_key, 0)
            row.cells[1].text = f"{ttm_val:{fmt}}" if ttm_val else 'N/A'
            for j, h in enumerate(sorted_liq):
                val = h.get(metric_key, 0)
                row.cells[j + 2].text = f"{val:{fmt}}" if val else 'N/A'
        set_table_keep_together(liq_table)
        style_word_table(liq_table, has_row_headers=True)

    # Credit Ratios (10-Year History) - dates as columns, metrics as rows
    credit_hist = balance.get('credit_ratios_historical', [])
    credit_ratios = balance.get('credit_ratios', {})
    if credit_hist:
        doc.add_paragraph()
        doc.add_paragraph("Credit Ratios (10-Year History)", style='Heading 3')

        sorted_credit = sorted(credit_hist, key=lambda x: x.get('year', ''), reverse=True)
        credit_metrics = [
            ('Debt/Equity', 'debt_to_equity', '.2f'),
            ('Debt/Assets', 'debt_to_assets', '.2f'),
            ('LT Debt/Cap', 'long_term_debt_to_capitalization', '.2f'),
            ('Total Debt/Cap', 'total_debt_to_capitalization', '.2f'),
            ('Interest Coverage', 'interest_coverage', '.2f'),
            ('CF/Debt', 'cash_flow_to_debt', '.2f')
        ]

        num_cols = 2 + len(sorted_credit)
        credit_table = doc.add_table(rows=len(credit_metrics) + 1, cols=num_cols)
        credit_table.style = 'Table Grid'

        # Header row
        credit_table.rows[0].cells[0].text = 'Metric'
        credit_table.rows[0].cells[1].text = 'TTM'
        for j, h in enumerate(sorted_credit):
            credit_table.rows[0].cells[j + 2].text = h.get('year', '')

        # Data rows
        for i, (metric_name, metric_key, fmt) in enumerate(credit_metrics):
            row = credit_table.rows[i + 1]
            row.cells[0].text = metric_name
            ttm_val = credit_ratios.get(metric_key, 0)
            row.cells[1].text = f"{ttm_val:{fmt}}" if ttm_val else 'N/A'
            for j, h in enumerate(sorted_credit):
                val = h.get(metric_key, 0)
                row.cells[j + 2].text = f"{val:{fmt}}" if val else 'N/A'
        set_table_keep_together(credit_table)
        style_word_table(credit_table, has_row_headers=True)

    doc.add_paragraph()

    # Section 10: Technical Analysis
    doc.add_heading(t("section_10"), level=1)
    technical = report_data.get('technical_analysis', {})
    price_data = technical.get('price_data', {})
    moving_avgs = technical.get('moving_averages', {})

    if price_data:
        doc.add_paragraph(f"Current Price: ${_nz(price_data.get('current_price', 0)):.2f}")
        doc.add_paragraph(f"Day Change: {_nz(price_data.get('change_percent', 0)):+.2f}%")
        doc.add_paragraph(f"52W High: ${_nz(price_data.get('year_high', 0)):.2f}")
        doc.add_paragraph(f"52W Low: ${_nz(price_data.get('year_low', 0)):.2f}")

    if moving_avgs:
        doc.add_heading("Moving Averages", level=2)
        ma_table = doc.add_table(rows=5, cols=3)
        ma_table.style = 'Table Grid'
        ma_items = [
            ("SMA 10", f"${_nz(moving_avgs.get('sma_10', 0)):.2f}", f"{_nz(moving_avgs.get('price_vs_sma_10', 0)):+.2f}%"),
            ("SMA 20", f"${_nz(moving_avgs.get('sma_20', 0)):.2f}", f"{_nz(moving_avgs.get('price_vs_sma_20', 0)):+.2f}%"),
            ("SMA 50", f"${_nz(moving_avgs.get('sma_50', 0)):.2f}", f"{_nz(moving_avgs.get('price_vs_sma_50', 0)):+.2f}%"),
            ("SMA 100", f"${_nz(moving_avgs.get('sma_100', 0)):.2f}", "N/A"),
            ("SMA 200", f"${_nz(moving_avgs.get('sma_200', 0)):.2f}", f"{_nz(moving_avgs.get('price_vs_sma_200', 0)):+.2f}%"),
        ]
        for i, (ma, val, vs) in enumerate(ma_items):
            ma_table.rows[i].cells[0].text = ma
            ma_table.rows[i].cells[1].text = val
            ma_table.rows[i].cells[2].text = vs
        set_table_keep_together(ma_table)
        style_word_table(ma_table, has_row_headers=True)

    doc.add_paragraph()

    # Section 11: Management
    doc.add_heading(t("section_11"), level=1)
    management = report_data.get('management', {})
    key_execs = management.get('key_executives', []) if isinstance(management, dict) else management

    if key_execs:
        exec_table = doc.add_table(rows=min(len(key_execs), 10) + 1, cols=3)
        exec_table.style = 'Table Grid'
        exec_table.rows[0].cells[0].text = "Name"
        exec_table.rows[0].cells[1].text = "Title"
        exec_table.rows[0].cells[2].text = "Pay"

        for i, exec in enumerate(key_execs[:10], 1):
            if isinstance(exec, dict):
                exec_table.rows[i].cells[0].text = exec.get('name', 'N/A')
                exec_table.rows[i].cells[1].text = exec.get('title', 'N/A')
                pay = exec.get('pay')
                exec_table.rows[i].cells[2].text = f"${pay:,.0f}" if pay else 'N/A'
        set_table_keep_together(exec_table)
        style_word_table(exec_table, has_row_headers=False)

    doc.add_paragraph()

    # Investment Thesis
    thesis = report_data.get('investment_thesis', {})
    if thesis:
        doc.add_heading("Investment Thesis", level=1)

        if thesis.get('summary'):
            doc.add_heading("Executive Summary", level=2)
            doc.add_paragraph(strip_markdown(thesis['summary']))

        if thesis.get('bull_case'):
            doc.add_heading("Bull Case", level=2)
            for point in thesis['bull_case']:
                doc.add_paragraph(f"• {strip_markdown(point)}", style='List Bullet')

        if thesis.get('bear_case'):
            doc.add_heading("Bear Case", level=2)
            for point in thesis['bear_case']:
                doc.add_paragraph(f"• {strip_markdown(point)}", style='List Bullet')

    # Competitive Analysis
    comp_analysis = report_data.get('competitive_analysis', {})
    if comp_analysis:
        doc.add_heading("Competitive Analysis", level=1)

        if comp_analysis.get('moat_analysis'):
            doc.add_heading("Moat Analysis", level=2)
            doc.add_paragraph(strip_markdown(comp_analysis['moat_analysis']))

        if comp_analysis.get('competitive_position'):
            doc.add_heading("Competitive Position", level=2)
            doc.add_paragraph(strip_markdown(comp_analysis['competitive_position']))

    # Signature
    doc.add_paragraph()
    sig1 = doc.add_paragraph("David A Quinn - 617-905-7415")
    sig1.alignment = WD_ALIGN_PARAGRAPH.CENTER
    sig2 = doc.add_paragraph("Targeted Equity Consulting Group")
    sig2.alignment = WD_ALIGN_PARAGRAPH.CENTER
    sig3 = doc.add_paragraph("daquinn@targetedequityconsulting.com")
    sig3.alignment = WD_ALIGN_PARAGRAPH.CENTER

    # Glossary
    doc.add_heading("Glossary", level=1)
    glossary_items = [
        "DSO (Days Sales Outstanding) - Average days to collect payment from customers after a sale. Lower is better.",
        "DIO (Days Inventory Outstanding) - Average days inventory is held before being sold. Lower is better.",
        "DPO (Days Payable Outstanding) - Average days to pay suppliers. Higher preserves cash longer.",
        "CCC (Cash Conversion Cycle) - Days from paying suppliers to collecting from customers (DSO + DIO - DPO). Lower or negative is better.",
        "ROIC (Return on Invested Capital) - Measures how efficiently a company uses capital to generate profits.",
        "WACC (Weighted Average Cost of Capital) - The average rate a company pays to finance its assets.",
        "EV/EBITDA - Enterprise Value to Earnings Before Interest, Taxes, Depreciation & Amortization.",
        "FCF (Free Cash Flow) - Cash generated after capital expenditures, available for dividends, buybacks, or debt repayment.",
        "TTM - Trailing Twelve Months.",
    ]
    for item in glossary_items:
        p = doc.add_paragraph(item)
        p.style = 'List Bullet'

    # Save to buffer
    buffer = BytesIO()
    doc.save(buffer)
    buffer.seek(0)
    return buffer


def format_large_number(value):
    """Format large numbers with B/M suffix"""
    if value is None or value == 0:
        return "N/A"
    if abs(value) >= 1e9:
        return f"${value/1e9:.2f}B"
    elif abs(value) >= 1e6:
        return f"${value/1e6:.2f}M"
    else:
        return f"${value:,.0f}"


def format_percent(value, multiplier=1):
    """Format percentage values"""
    if value is None or value == 0:
        return "N/A"
    return f"{value * multiplier:.1f}%"


def display_company_details(overview: Dict[str, Any]):
    """Display Section 1: Company Details"""
    st.markdown("### 1. Company Details")

    # Format values
    price = f"${_nz(overview.get('price', 0)):.2f}" if overview.get('price') else "N/A"
    market_cap = format_large_number(overview.get('market_cap', 0))
    high_52 = f"${_nz(overview.get('week_52_high')):.2f}" if isinstance(overview.get('week_52_high'), (int, float)) else "N/A"
    low_52 = f"${_nz(overview.get('week_52_low')):.2f}" if isinstance(overview.get('week_52_low'), (int, float)) else "N/A"
    beta = overview.get('beta')
    beta_str = f"{beta:.2f}" if isinstance(beta, (int, float)) and beta else "N/A"
    employees = overview.get('employees')
    # Handle int, float, or string
    if isinstance(employees, int):
        employees_str = f"{employees:,}"
    elif isinstance(employees, float):
        employees_str = f"{int(employees):,}"
    elif isinstance(employees, str) and employees.isdigit():
        employees_str = f"{int(employees):,}"
    else:
        employees_str = str(employees) if employees and employees != "N/A" else "N/A"

    # Format enterprise value with T for trillions
    ev = overview.get('enterprise_value', 0)
    if ev and ev > 0:
        if ev >= 1e12:
            ev_str = f"${ev/1e12:.2f}T"
        elif ev >= 1e9:
            ev_str = f"${ev/1e9:.2f}B"
        elif ev >= 1e6:
            ev_str = f"${ev/1e6:.2f}M"
        else:
            ev_str = f"${ev:,.0f}"
    else:
        ev_str = "N/A"

    # Format dividend yield
    div_yield = overview.get('dividend_yield', 0)
    div_yield_str = f"{div_yield:.2f}%" if isinstance(div_yield, (int, float)) and div_yield else "N/A"

    headquarters = overview.get('headquarters', 'N/A')

    # 6-column layout
    col1, col2, col3, col4, col5, col6 = st.columns(6)

    with col1:
        st.metric("Ticker", overview.get('ticker', 'N/A'))
        st.metric("Industry", overview.get('industry', 'N/A'))

    with col2:
        st.metric("Current Price", price)
        st.metric("Sector", overview.get('sector', 'N/A'))

    with col3:
        st.metric("Market Cap", market_cap)
        st.metric("Headquarters", headquarters)

    with col4:
        st.metric("Enterprise Value", ev_str)
        st.metric("Beta", beta_str)

    with col5:
        st.metric("52-Week High", high_52)
        st.metric("Employees", employees_str)

    with col6:
        st.metric("52-Week Low", low_52)
        st.metric("Dividend Yield", div_yield_str)


def display_business_overview(overview: Dict[str, Any]):
    """Display Section 2: Business Overview - Critical section for investor understanding"""
    st.markdown("### 2. Business Overview")

    description = overview.get('description', 'No description available')

    if description and description != 'No description available':
        # Render the markdown directly - Streamlit handles ## headers and **bold** natively
        st.markdown(description)

        # Add a visual separator after this important section
        st.markdown("---")
    else:
        st.warning("Business overview not available. This may be due to limited data for this ticker.")


def display_revenue_segments(revenue_data: Dict[str, Any]):
    """Display Section 5: Revenue and Margins"""
    st.markdown("### 5. Revenue and Margins")

    # Historical Revenue & Margins Table (10 years + estimates)
    historical_margins = revenue_data.get('historical_margins', [])
    estimates = revenue_data.get('estimates', {})
    if historical_margins:
        st.markdown("**Revenue & Margins - 8 Year History + Estimates**")

        # Helper function to format revenue
        def format_rev(rev):
            if rev is None or rev == 0:
                return "N/A"
            if rev >= 1e9:
                return f"${rev/1e9:.1f}B"
            elif rev >= 1e6:
                return f"${rev/1e6:.0f}M"
            else:
                return f"${rev:,.0f}"

        # Reverse for chronological order (oldest first, newest last, then estimates)
        hist_data = list(reversed(historical_margins[:8]))

        # Build DataFrame for display
        periods = [m.get('period', 'N/A') for m in hist_data]
        revenues = [format_rev(m.get('revenue', 0)) for m in hist_data]
        gross_margins = [f"{_nz(m['gross_margin']):.1f}%" if m.get('gross_margin') is not None else "N/A" for m in hist_data]
        operating_margins = [f"{_nz(m['operating_margin']):.1f}%" if m.get('operating_margin') is not None else "N/A" for m in hist_data]
        net_margins = [f"{_nz(m['net_margin']):.1f}%" if m.get('net_margin') is not None else "N/A" for m in hist_data]

        # Add estimates
        est1 = estimates.get('year_1', {})
        est2 = estimates.get('year_2', {})
        if est1:
            periods.append(est1.get('period', '+1Y'))
            revenues.append(format_rev(est1.get('revenue')))
            gm1 = est1.get('gross_margin')
            gross_margins.append(f"{gm1:.1f}%" if gm1 else "N/A")
            om1 = est1.get('operating_margin')
            operating_margins.append(f"{om1:.1f}%" if om1 else "N/A")
            nm1 = est1.get('net_margin')
            net_margins.append(f"{nm1:.1f}%" if nm1 else "N/A")
        if est2:
            periods.append(est2.get('period', '+2Y'))
            revenues.append(format_rev(est2.get('revenue')))
            gm2 = est2.get('gross_margin')
            gross_margins.append(f"{gm2:.1f}%" if gm2 else "N/A")
            om2 = est2.get('operating_margin')
            operating_margins.append(f"{om2:.1f}%" if om2 else "N/A")
            nm2 = est2.get('net_margin')
            net_margins.append(f"{nm2:.1f}%" if nm2 else "N/A")

        margin_df = pd.DataFrame({
            'Metric': ['Revenue', 'Gross Margin', 'Op. Margin', 'Net Margin'],
            **{period: [revenues[i], gross_margins[i], operating_margins[i], net_margins[i]] for i, period in enumerate(periods)}
        })
        st.dataframe(margin_df, use_container_width=True, hide_index=True)
    else:
        # Fallback to simple margins
        margins = revenue_data.get('margins', {})
        if margins:
            st.markdown("**Margins**")
            margin_df = pd.DataFrame([
                {"Metric": "Gross Margin", "Value": f"{_nz(margins.get('gross_margin', 0)):.2f}%"},
                {"Metric": "Operating Margin", "Value": f"{_nz(margins.get('operating_margin', 0)):.2f}%"},
                {"Metric": "Net Margin", "Value": f"{_nz(margins.get('net_margin', 0)):.2f}%"},
            ])
            st.dataframe(margin_df, use_container_width=True, hide_index=True)

    # Segments
    st.markdown("**Segments**")
    segments = revenue_data.get('segments', [])
    if segments:
        # Build segment table
        segment_data = []
        total_rev = sum(s.get('revenue', 0) or 0 for s in segments)
        for segment in segments[:10]:
            name = segment.get('name', 'N/A')
            revenue = segment.get('revenue', 0)
            if revenue and revenue > 0:
                pct = (revenue / total_rev * 100) if total_rev > 0 else 0
                segment_data.append({
                    "Segment": name,
                    "Revenue": format_large_number(revenue),
                    "% of Total": f"{pct:.1f}%"
                })
        if segment_data:
            st.dataframe(pd.DataFrame(segment_data), use_container_width=True, hide_index=True)

    # Show AI analysis if available
    if segments and segments[0].get('ai_analysis'):
        with st.expander("AI Segment Analysis"):
            st.markdown(segments[0]['ai_analysis'])


def display_recent_highlights(highlights_data):
    """Display Section 4: Highlights from Recent Quarters with table and QoQ commentary"""
    st.markdown("### 4. Highlights from Recent Quarters")

    # Handle both old list format and new dict format
    if isinstance(highlights_data, list):
        # Legacy format - convert to new format
        quarterly_data = []
        ai_summary = highlights_data[0].get('ai_summary', '') if highlights_data else ''
        qoq_commentary = {"positive": [], "negative": []}
    else:
        quarterly_data = highlights_data.get('quarterly_data', [])
        ai_summary = highlights_data.get('ai_summary', '')
        qoq_commentary = highlights_data.get('qoq_commentary', {"positive": [], "negative": []})

    # Create quarterly metrics table with dates across top
    if quarterly_data:
        # Define core metrics to display
        metrics = [
            ('Revenue', 'revenue', 'B'),
            ('Gross Profit', 'gross_profit', 'B'),
            ('Gross Margin', 'gross_margin', '%'),
            ('Operating Income', 'operating_income', 'B'),
            ('Operating Margin', 'operating_margin', '%'),
            ('Net Income', 'net_income', 'B'),
            ('EPS', 'eps', '$'),
            ('Op. Cash Flow', 'operating_cash_flow', 'B'),
        ]

        # Check for unique company-specific data availability
        has_deferred_revenue = any(q.get('deferred_revenue', 0) > 0 for q in quarterly_data)
        has_eps_surprise = any(q.get('eps_surprise') is not None for q in quarterly_data)

        # Add unique metrics if available
        if has_deferred_revenue:
            metrics.append(('Deferred Revenue', 'deferred_revenue', 'B'))
        if has_eps_surprise:
            metrics.append(('EPS Surprise', 'eps_surprise', 'surprise'))

        # Build table data
        table_data = []
        for metric_name, metric_key, fmt_type in metrics:
            row = {'Metric': metric_name}
            for q in quarterly_data:
                quarter_label = q.get('quarter', '')
                val = q.get(metric_key, 0) if metric_key != 'eps_surprise' else q.get(metric_key)
                if fmt_type == 'B':
                    row[quarter_label] = f"${val/1e9:.2f}B" if val else 'N/A'
                elif fmt_type == '%':
                    row[quarter_label] = f"{val:.1f}%" if val else 'N/A'
                elif fmt_type == '$':
                    row[quarter_label] = f"${val:.2f}" if val else 'N/A'
                elif fmt_type == 'surprise':
                    row[quarter_label] = f"{val:+.1f}%" if val is not None else 'N/A'
            table_data.append(row)

        # Display table
        df = pd.DataFrame(table_data)
        columns = ['Metric'] + [q.get('quarter', '') for q in quarterly_data]
        ordered_cols = [c for c in columns if c in df.columns]
        df = df[ordered_cols]
        st.dataframe(df, use_container_width=True, hide_index=True)

        # QoQ Commentary
        st.markdown("#### Quarter-over-Quarter Changes")
        col1, col2 = st.columns(2)

        with col1:
            st.markdown("**Positive Trends:**")
            if qoq_commentary.get('positive'):
                for change in qoq_commentary['positive']:
                    st.markdown(f"- :green[{change}]")
            else:
                st.write("No significant positive changes")

        with col2:
            st.markdown("**Areas of Concern:**")
            if qoq_commentary.get('negative'):
                for change in qoq_commentary['negative']:
                    st.markdown(f"- :red[{change}]")
            else:
                st.write("No significant concerns")

    # Key Business Drivers (AI-extracted, company-specific KPIs)
    key_drivers = highlights_data.get('key_drivers', []) if isinstance(highlights_data, dict) else []
    if key_drivers:
        st.markdown("#### Key Business Drivers")
        st.caption("AI-identified metrics most important to this company")

        # Display as a table
        drivers_data = []
        for driver in key_drivers:
            change = driver.get('change', '')
            # Color code the change
            if change.startswith('+') or 'increase' in change.lower() or 'growth' in change.lower():
                change_display = f":green[{change}]"
            elif change.startswith('-') or 'decrease' in change.lower() or 'decline' in change.lower():
                change_display = f":red[{change}]"
            else:
                change_display = change

            drivers_data.append({
                'Metric': driver.get('name', ''),
                'Value': driver.get('value', ''),
                'Change': driver.get('change', ''),
                'Insight': driver.get('insight', '')
            })

        if drivers_data:
            drivers_df = pd.DataFrame(drivers_data)
            st.dataframe(drivers_df, use_container_width=True, hide_index=True)

    # Show AI summary if available
    if ai_summary:
        with st.expander("AI Quarterly Trends Analysis", expanded=False):
            st.markdown(ai_summary)


def display_competitive_advantages(report_data: Dict[str, Any]):
    """Display Section 5: Competitive Landscape with competitors and analysis"""
    st.markdown("### 5. Competitive Landscape")

    # Competitive analysis details
    competitive_analysis = report_data.get('competitive_analysis', {})

    # Key Competitors Table
    key_competitors = competitive_analysis.get('key_competitors', [])
    if key_competitors:
        st.markdown("**Key Competitors:**")
        comp_data = []
        for comp in key_competitors[:5]:
            comp_data.append({
                'Competitor': comp.get('name', 'N/A'),
                'Ticker': comp.get('ticker', 'N/A'),
                'Competitive Threat': comp.get('threat', 'N/A'),
                'Their Strength': comp.get('strength', 'N/A')
            })
        if comp_data:
            st.dataframe(pd.DataFrame(comp_data), use_container_width=True, hide_index=True)

    # Emerging Competitors Table
    emerging_competitors = competitive_analysis.get('emerging_competitors', [])
    if emerging_competitors:
        st.markdown("**Emerging Competitors:**")
        emerg_data = []
        for emerg in emerging_competitors[:3]:
            emerg_data.append({
                'Competitor': emerg.get('name', 'N/A'),
                'Threat Level': emerg.get('threat', 'N/A'),
                'Disruption Potential': emerg.get('disruption', 'N/A')
            })
        if emerg_data:
            st.dataframe(pd.DataFrame(emerg_data), use_container_width=True, hide_index=True)

    # Key advantages list
    advantages = report_data.get('competitive_advantages', [])
    if not advantages:
        advantages = competitive_analysis.get('competitive_advantages', [])
    if advantages:
        st.markdown("**Competitive Advantages:**")
        for i, advantage in enumerate(advantages[:5], 1):
            st.write(f"{i}. {advantage}")

    # Moat Analysis
    moat = competitive_analysis.get('moat_analysis', '')
    if moat and len(moat) > 10:
        with st.expander("Moat Analysis", expanded=True):
            st.markdown(moat)

    # Market Dynamics
    dynamics = competitive_analysis.get('market_dynamics', '')
    if dynamics and len(dynamics) > 10:
        with st.expander("Market Dynamics", expanded=True):
            st.markdown(dynamics)


def display_key_metrics(metrics: Dict[str, Any]):
    """Display Section 6: Key Metrics"""
    st.markdown("### 6. Key Metrics")

    # Revenue Growth & Margins Table
    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**Growth & Margins**")

        def fmt_pct(val):
            if val is None or (isinstance(val, (int, float)) and val == 0):
                return 'N/A'
            return f"{val:.1f}%"

        growth_data = pd.DataFrame([
            {
                "Metric": "Revenue Growth",
                "5 Year Avg": fmt_pct(metrics.get('revenue_growth_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('revenue_growth_3yr')),
                "TTM": fmt_pct(metrics.get('revenue_growth_ttm')),
                "Est 1 Yr": fmt_pct(metrics.get('revenue_growth_est_1yr')),
                "Est 2 Yr": fmt_pct(metrics.get('revenue_growth_est_2yr')),
            },
            {
                "Metric": "Gross Margin",
                "5 Year Avg": fmt_pct(metrics.get('gross_margin_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('gross_margin_3yr')),
                "TTM": fmt_pct(metrics.get('gross_margin', 0) * 100),
                "Est 1 Yr": fmt_pct(metrics.get('gross_margin_est_1yr')),
                "Est 2 Yr": fmt_pct(metrics.get('gross_margin_est_2yr')),
            },
            {
                "Metric": "Operating Margin",
                "5 Year Avg": fmt_pct(metrics.get('operating_margin_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('operating_margin_3yr')),
                "TTM": fmt_pct(metrics.get('operating_margin', 0) * 100),
                "Est 1 Yr": fmt_pct(metrics.get('operating_margin_est_1yr')),
                "Est 2 Yr": fmt_pct(metrics.get('operating_margin_est_2yr')),
            },
            {
                "Metric": "Net Income Margin",
                "5 Year Avg": fmt_pct(metrics.get('net_income_margin_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('net_income_margin_3yr')),
                "TTM": fmt_pct(metrics.get('net_margin', 0) * 100),
                "Est 1 Yr": fmt_pct(metrics.get('net_income_margin_est_1yr')),
                "Est 2 Yr": fmt_pct(metrics.get('net_income_margin_est_2yr')),
            },
        ])
        st.dataframe(growth_data, use_container_width=True, hide_index=True)

    with col2:
        st.markdown("**Return Metrics**")

        returns_data = pd.DataFrame([
            {
                "Metric": "ROIC",
                "5 Year Avg": fmt_pct(metrics.get('roic_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('roic_3yr')),
                "TTM": fmt_pct(metrics.get('roic')),
            },
            {
                "Metric": "ROE",
                "5 Year Avg": fmt_pct(metrics.get('roe_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('roe_3yr')),
                "TTM": fmt_pct(metrics.get('roe')),
            },
            {
                "Metric": "ROA",
                "5 Year Avg": fmt_pct(metrics.get('roa_5yr')),
                "3 Yr Avg": fmt_pct(metrics.get('roa_3yr')),
                "TTM": fmt_pct(metrics.get('roa')),
            },
            {
                "Metric": "WACC",
                "5 Year Avg": "-",
                "3 Yr Avg": "-",
                "TTM": fmt_pct(metrics.get('wacc')),
            },
        ])
        st.dataframe(returns_data, use_container_width=True, hide_index=True)


def display_valuations(valuations: Dict[str, Any]):
    """Display Section 7: Valuations with dates as columns and metrics as rows"""
    st.markdown("### 7. Valuations")

    current_val = valuations.get('current', valuations)
    historical = valuations.get('historical', [])

    # Build transposed table: metrics as rows, dates as columns
    # Columns: Metric, TTM, then years from most recent to oldest
    metrics = [
        ('P/E', 'pe_ratio'),
        ('EV/EBITDA', 'ev_to_ebitda'),
        ('P/S', 'price_to_sales'),
        ('P/B', 'price_to_book'),
        ('Price/FCF', 'price_to_fcf'),
        ('PEG Ratio', 'peg_ratio'),
        ('Div Yld', 'dividend_yield')
    ]

    # Sort historical by year descending (most recent first)
    sorted_historical = sorted(historical, key=lambda x: x.get('year', ''), reverse=True)

    # Build column headers: Metric, TTM, then years
    columns = ['Metric', 'TTM'] + [h.get('year', '') for h in sorted_historical]

    # Build rows for each metric
    table_data = []
    for metric_name, metric_key in metrics:
        row = {'Metric': metric_name}
        # TTM value
        ttm_val = current_val.get(metric_key, 0)
        if metric_key == 'dividend_yield' and ttm_val:
            row['TTM'] = f"{ttm_val * 100:.2f}%" if ttm_val < 1 else f"{ttm_val:.2f}%"
        else:
            row['TTM'] = f"{ttm_val:.2f}" if ttm_val else 'N/A'

        # Historical values
        for h in sorted_historical:
            year = h.get('year', '')
            val = h.get(metric_key, 0)
            if metric_key == 'dividend_yield' and val:
                row[year] = f"{val * 100:.2f}%" if val < 1 else f"{val:.2f}%"
            else:
                row[year] = f"{val:.2f}" if val else 'N/A'
        table_data.append(row)

    # Display as dataframe
    if table_data:
        df = pd.DataFrame(table_data)
        # Reorder columns to match expected order
        ordered_cols = [c for c in columns if c in df.columns]
        df = df[ordered_cols]
        st.dataframe(df, use_container_width=True, hide_index=True)


def display_balance_sheet(balance_sheet: Dict[str, Any]):
    """Display Section 8: Balance Sheet / Credit Metrics"""
    st.markdown("### 8. Balance Sheet / Credit Metrics")

    current = balance_sheet.get('current', {})

    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**Balance Sheet Summary**")
        if current:
            bs_data = pd.DataFrame([
                {"Item": "As of (latest filed quarter)", "Value": current.get('date', 'N/A')},
                {"Item": "Total Assets", "Value": format_large_number(current.get('total_assets'))},
                {"Item": "Total Liabilities", "Value": format_large_number(current.get('total_liabilities'))},
                {"Item": "Total Equity", "Value": format_large_number(current.get('total_equity'))},
                {"Item": "Cash & Equivalents", "Value": format_large_number(current.get('cash_and_equivalents'))},
                {"Item": "Total Liquid Assets (cash + ST/LT investments)", "Value": format_large_number(current.get('total_cash'))},
                {"Item": "Total Debt", "Value": format_large_number(current.get('total_debt'))},
                {"Item": "Net Debt / (Net Cash)", "Value": format_large_number(current.get('net_debt'))},
                {"Item": "Working Capital", "Value": format_large_number(current.get('working_capital'))},
            ])
            st.dataframe(bs_data, use_container_width=True, hide_index=True)

    with col2:
        st.markdown("**Liquidity Ratios (TTM)**")
        liquidity = balance_sheet.get('liquidity_ratios', {})
        if liquidity:
            liq_data = pd.DataFrame([
                {"Ratio": "Current Ratio", "Value": f"{_nz(liquidity.get('current_ratio', 0)):.2f}"},
                {"Ratio": "Quick Ratio", "Value": f"{_nz(liquidity.get('quick_ratio', 0)):.2f}"},
                {"Ratio": "Cash Ratio", "Value": f"{_nz(liquidity.get('cash_ratio', 0)):.2f}"},
                {"Ratio": "DSO", "Value": f"{_nz(liquidity.get('days_sales_outstanding', 0)):.0f} days"},
                {"Ratio": "DIO", "Value": f"{_nz(liquidity.get('days_inventory_outstanding', 0)):.0f} days"},
                {"Ratio": "Cash Conversion Cycle", "Value": f"{_nz(liquidity.get('cash_conversion_cycle', 0)):.0f} days"},
            ])
            st.dataframe(liq_data, use_container_width=True, hide_index=True)

    # Historical ratios - transposed (dates as columns, metrics as rows)
    liq_hist = balance_sheet.get('liquidity_ratios_historical', [])
    credit_hist = balance_sheet.get('credit_ratios_historical', [])
    liquidity = balance_sheet.get('liquidity_ratios', {})
    credit_ratios = balance_sheet.get('credit_ratios', {})

    if liq_hist:
        with st.expander("Liquidity Ratios (10-Year History)"):
            # Sort by year descending (most recent first)
            sorted_liq = sorted(liq_hist, key=lambda x: x.get('year', ''), reverse=True)

            # Define metrics
            liq_metrics = [
                ('Current Ratio', 'current_ratio', '.2f'),
                ('Quick Ratio', 'quick_ratio', '.2f'),
                ('Cash Ratio', 'cash_ratio', '.2f'),
                ('DSO', 'days_sales_outstanding', '.0f'),
                ('DIO', 'days_inventory_outstanding', '.0f'),
                ('DPO', 'days_payables_outstanding', '.0f'),
                ('Cash Conv. Cycle', 'cash_conversion_cycle', '.0f')
            ]

            # Build transposed table
            liq_table_data = []
            for metric_name, metric_key, fmt in liq_metrics:
                row = {'Metric': metric_name}
                # TTM value
                ttm_val = liquidity.get(metric_key, 0)
                row['TTM'] = f"{ttm_val:{fmt}}" if ttm_val else 'N/A'
                # Historical values
                for h in sorted_liq:
                    year = h.get('year', '')
                    val = h.get(metric_key, 0)
                    row[year] = f"{val:{fmt}}" if val else 'N/A'
                liq_table_data.append(row)

            if liq_table_data:
                liq_df = pd.DataFrame(liq_table_data)
                columns = ['Metric', 'TTM'] + [h.get('year', '') for h in sorted_liq]
                ordered_cols = [c for c in columns if c in liq_df.columns]
                liq_df = liq_df[ordered_cols]
                st.dataframe(liq_df, use_container_width=True, hide_index=True)

    if credit_hist:
        with st.expander("Credit Ratios (10-Year History)"):
            # Sort by year descending (most recent first)
            sorted_credit = sorted(credit_hist, key=lambda x: x.get('year', ''), reverse=True)

            # Define metrics
            credit_metrics = [
                ('Debt/Equity', 'debt_to_equity', '.2f'),
                ('Debt/Assets', 'debt_to_assets', '.2f'),
                ('LT Debt/Cap', 'long_term_debt_to_capitalization', '.2f'),
                ('Total Debt/Cap', 'total_debt_to_capitalization', '.2f'),
                ('Interest Coverage', 'interest_coverage', '.2f'),
                ('CF/Debt', 'cash_flow_to_debt', '.2f')
            ]

            # Build transposed table
            credit_table_data = []
            for metric_name, metric_key, fmt in credit_metrics:
                row = {'Metric': metric_name}
                # TTM value
                ttm_val = credit_ratios.get(metric_key, 0)
                row['TTM'] = f"{ttm_val:{fmt}}" if ttm_val else 'N/A'
                # Historical values
                for h in sorted_credit:
                    year = h.get('year', '')
                    val = h.get(metric_key, 0)
                    row[year] = f"{val:{fmt}}" if val else 'N/A'
                credit_table_data.append(row)

            if credit_table_data:
                credit_df = pd.DataFrame(credit_table_data)
                columns = ['Metric', 'TTM'] + [h.get('year', '') for h in sorted_credit]
                ordered_cols = [c for c in columns if c in credit_df.columns]
                credit_df = credit_df[ordered_cols]
                st.dataframe(credit_df, use_container_width=True, hide_index=True)


def display_technical_analysis(technical: Dict[str, Any]):
    """Display Section 9: Technical Analysis"""
    st.markdown("### 9. Technical Analysis")

    col1, col2, col3 = st.columns(3)

    # Price Data
    price_data = technical.get('price_data', {})
    with col1:
        st.markdown("**Price Summary**")
        if price_data:
            st.metric("Current Price", f"${_nz(price_data.get('current_price', 0)):.2f}")
            st.metric("Day Change", f"{_nz(price_data.get('change_percent', 0)):+.2f}%")
            st.metric("52W High", f"${_nz(price_data.get('year_high', 0)):.2f}")
            st.metric("52W Low", f"${_nz(price_data.get('year_low', 0)):.2f}")
            st.metric("% from 52W High", f"{_nz(price_data.get('pct_from_52w_high', 0)):+.1f}%")

    # Moving Averages
    moving_avgs = technical.get('moving_averages', {})
    with col2:
        st.markdown("**Moving Averages**")
        if moving_avgs:
            ma_data = pd.DataFrame([
                {"MA": "SMA 10", "Value": f"${_nz(moving_avgs.get('sma_10', 0)):.2f}", "vs Price": f"{_nz(moving_avgs.get('price_vs_sma_10', 0)):+.2f}%"},
                {"MA": "SMA 20", "Value": f"${_nz(moving_avgs.get('sma_20', 0)):.2f}", "vs Price": f"{_nz(moving_avgs.get('price_vs_sma_20', 0)):+.2f}%"},
                {"MA": "SMA 50", "Value": f"${_nz(moving_avgs.get('sma_50', 0)):.2f}", "vs Price": f"{_nz(moving_avgs.get('price_vs_sma_50', 0)):+.2f}%"},
                {"MA": "SMA 100", "Value": f"${_nz(moving_avgs.get('sma_100', 0)):.2f}", "vs Price": "N/A"},
                {"MA": "SMA 200", "Value": f"${_nz(moving_avgs.get('sma_200', 0)):.2f}", "vs Price": f"{_nz(moving_avgs.get('price_vs_sma_200', 0)):+.2f}%"},
            ])
            st.dataframe(ma_data, use_container_width=True, hide_index=True)

    # Momentum & Trend
    momentum = technical.get('momentum_indicators', {})
    trend = technical.get('trend_analysis', {})

    with col3:
        st.markdown("**Momentum & Trend**")

        rsi = momentum.get('rsi', {})
        if rsi:
            st.metric("RSI (14)", f"{_nz(rsi.get('value', 50)):.1f} - {rsi.get('signal', 'Neutral')}")

        macd = momentum.get('macd', {})
        if macd:
            st.metric("MACD", f"{_nz(macd.get('macd_line', 0)):.4f} ({macd.get('signal', 'N/A')})")

        stoch = momentum.get('stochastic', {})
        if stoch:
            st.metric("Stochastic %K", f"{_nz(stoch.get('k', 50)):.1f} ({stoch.get('signal', 'Neutral')})")

        if trend:
            # Overall Trend with signal
            overall_trend = trend.get('overall_trend', 'N/A')
            if overall_trend and 'up' in overall_trend.lower():
                trend_signal = 'Bullish'
            elif overall_trend and 'down' in overall_trend.lower():
                trend_signal = 'Bearish'
            else:
                trend_signal = 'Neutral'
            st.metric("Overall Trend", f"{overall_trend} - {trend_signal}")

            # Golden Cross with signal
            golden_cross = trend.get('golden_cross')
            gc_signal = 'Bullish' if golden_cross else 'Bearish'
            st.metric("Golden Cross", f"{'Yes' if golden_cross else 'No'} - {gc_signal}")

            # Above SMA 50 with signal
            above_50 = trend.get('above_sma_50')
            sma50_signal = 'Bullish' if above_50 else 'Bearish'
            st.metric("Above SMA 50", f"{'Yes' if above_50 else 'No'} - {sma50_signal}")

            # Above SMA 200 with signal
            above_200 = trend.get('above_sma_200')
            sma200_signal = 'Bullish' if above_200 else 'Bearish'
            st.metric("Above SMA 200", f"{'Yes' if above_200 else 'No'} - {sma200_signal}")

    # Volatility and Support/Resistance
    volatility = technical.get('volatility_indicators', {})
    support_resistance = technical.get('support_resistance', {})

    with st.expander("Volatility & Support/Resistance"):
        col1, col2 = st.columns(2)

        with col1:
            st.markdown("**Volatility Indicators**")
            atr = volatility.get('atr', {})
            bb = volatility.get('bollinger_bands', {})
            if atr:
                st.write(f"ATR (14): {_nz(atr.get('value', 0)):.2f} ({_nz(atr.get('atr_percent', 0)):.2f}%)")
            if bb:
                st.write(f"Bollinger Upper: ${_nz(bb.get('upper', 0)):.2f}")
                st.write(f"Bollinger Middle: ${_nz(bb.get('middle', 0)):.2f}")
                st.write(f"Bollinger Lower: ${_nz(bb.get('lower', 0)):.2f}")
                st.write(f"BB Width: {_nz(bb.get('width', 0)):.2f}%")
                st.write(f"BB %B: {_nz(bb.get('percent_b', 0)):.2f}% ({bb.get('signal', 'N/A')})")

        with col2:
            st.markdown("**Support/Resistance**")
            if support_resistance:
                st.write(f"Pivot Point: ${_nz(support_resistance.get('pivot', 0)):.2f}")
                st.write(f"Resistance 1: ${_nz(support_resistance.get('resistance_1', 0)):.2f}")
                st.write(f"Resistance 2: ${_nz(support_resistance.get('resistance_2', 0)):.2f}")
                st.write(f"Support 1: ${_nz(support_resistance.get('support_1', 0)):.2f}")
                st.write(f"Support 2: ${_nz(support_resistance.get('support_2', 0)):.2f}")


def display_risks(risks: Dict[str, Any]):
    """Display Section 10: Risks and Red Flags"""
    st.markdown("### 10. Risks and Red Flags")

    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**A) Company Red Flags**")
        company_specific = risks.get('company_specific', [])
        for i, risk in enumerate(company_specific[:8], 1):
            st.write(f"{i}. {risk}")

    with col2:
        st.markdown("**B) General Risks**")
        general = risks.get('general', [])
        for i, risk in enumerate(general[:8], 1):
            st.write(f"{i}. {risk}")


def display_management(management: Dict[str, Any]):
    """Display Section 11: Management"""
    st.markdown("### 11. Management")

    # If management is a list (old format), convert
    if isinstance(management, list):
        key_executives = management
        insider_trading = {}
    else:
        key_executives = management.get('key_executives', management) if isinstance(management, dict) else management
        insider_trading = management.get('insider_trading', {}) if isinstance(management, dict) else {}

    # Key Executives
    if key_executives:
        st.markdown("**Key Executives**")
        exec_data = []
        for exec in key_executives[:10]:
            if isinstance(exec, dict):
                pay = exec.get('pay')
                pay_str = f"${pay:,.0f}" if pay else 'N/A'
                exec_data.append({
                    "Name": exec.get('name', 'N/A'),
                    "Title": exec.get('title', 'N/A'),
                    "Pay": pay_str,
                    "Stock Held": exec.get('stock_held', 'N/A'),
                    "Prior Employers": exec.get('prior_employers', 'N/A')
                })

        if exec_data:
            st.dataframe(pd.DataFrame(exec_data), use_container_width=True, hide_index=True)

    # Insider Trading
    if insider_trading:
        st.markdown("**Insider Trading (Last 3 Months)**")
        col1, col2 = st.columns(2)
        with col1:
            st.metric("Buys", f"{insider_trading.get('buys_count', 0)} (${_nz(insider_trading.get('buys_value', 0)):,.0f})")
        with col2:
            st.metric("Sells", f"{insider_trading.get('sells_count', 0)} (${_nz(insider_trading.get('sells_value', 0)):,.0f})")


def display_competitive_analysis(comp_analysis: Dict[str, Any]):
    """Display Competitive Analysis (AI-powered)"""
    st.markdown("### Competitive Analysis")

    if comp_analysis.get('moat_analysis'):
        with st.expander("Moat Analysis", expanded=True):
            st.markdown(comp_analysis['moat_analysis'])

    if comp_analysis.get('competitive_position'):
        with st.expander("Competitive Position"):
            st.markdown(comp_analysis['competitive_position'])

    if comp_analysis.get('market_dynamics'):
        with st.expander("Market Dynamics"):
            st.markdown(comp_analysis['market_dynamics'])

    if comp_analysis.get('competitive_advantages'):
        with st.expander("Key Competitive Advantages"):
            for adv in comp_analysis['competitive_advantages']:
                st.write(f"- {adv}")

    if comp_analysis.get('industry_analysis'):
        with st.expander("Industry-Specific Analysis"):
            st.markdown(comp_analysis['industry_analysis'])


def display_investment_thesis(thesis: Dict[str, Any]):
    """Display Investment Thesis"""
    st.markdown("### Investment Thesis")

    if thesis.get('summary'):
        st.markdown("**Executive Summary**")
        st.markdown(thesis['summary'])

    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**Bull Case**")
        for point in thesis.get('bull_case', []):
            st.write(f"- {point}")

    with col2:
        st.markdown("**Bear Case**")
        for point in thesis.get('bear_case', []):
            st.write(f"- {point}")

    if thesis.get('key_metrics_to_watch'):
        with st.expander("Key Metrics to Watch"):
            for metric in thesis['key_metrics_to_watch']:
                st.write(f"- {metric}")

    if thesis.get('catalysts'):
        with st.expander("Upcoming Catalysts"):
            for catalyst in thesis['catalysts']:
                st.write(f"- {catalyst}")


def display_deep_dive(deep_dive: Dict[str, Any]):
    """Render the Opus deep dive section in Streamlit (synthesis + sub-agent appendix)."""
    if not deep_dive:
        return
    status = deep_dive.get("status")
    if status == "skipped":
        st.warning("Strategic Deep Dive skipped — ANTHROPIC_API_KEY not configured.")
        return

    st.markdown("### Strategic Deep Dive")
    model_label = deep_dive.get("model", "claude-opus")
    st.caption(f"Premium multi-agent analysis · {model_label}")

    sources_used = deep_dive.get("sources_used", {}) or {}
    src_chips = []
    if sources_used.get("earnings"): src_chips.append("Earnings analysis")
    if sources_used.get("annual_report"): src_chips.append("Annual report analysis")
    if sources_used.get("prior_report"): src_chips.append("Prior company report")
    if sources_used.get("additional"): src_chips.append("Additional research")
    if sources_used.get("user_notes"): src_chips.append("Analyst notes")
    if src_chips:
        st.caption("Sources incorporated: " + "  ·  ".join(src_chips))

    if status == "error":
        st.error("Synthesis failed for all sub-agents. See log.")
        return

    synth = deep_dive.get("synthesis", {}) or {}
    if synth.get("status") == "success" and synth.get("analysis"):
        st.markdown(synth.get("analysis"))
    elif status == "partial":
        st.warning("Synthesis unavailable. Sub-agent memos shown below.")

    subagents = deep_dive.get("subagents", {}) or {}
    if subagents:
        with st.expander("Sub-agent memos (verbatim)", expanded=False):
            for aid, r in subagents.items():
                icon = "✅" if r.get("status") == "success" else "❌"
                st.markdown(f"#### {r.get('emoji','')}  {r.get('name', aid)} {icon}")
                if r.get("status") == "success":
                    st.markdown(r.get("analysis", ""))
                else:
                    st.error(r.get("analysis", "Sub-agent failed."))
                st.divider()

    usage = deep_dive.get("token_usage", {}) or {}
    if usage.get("input") or usage.get("output"):
        st.caption(
            f"Token usage — input {_nz(usage.get('input', 0)):,}  ·  "
            f"output {_nz(usage.get('output', 0)):,}"
        )


def display_multi_agent_analysis(agent_results: Dict[str, Any]):
    """Display analysis from all 10 specialized agents."""
    st.markdown("### Multi-Agent Analysis")
    st.markdown("*10 specialized AI agents analyzed this company in parallel*")

    # Create 2 columns for agents
    col1, col2 = st.columns(2)

    agent_list = list(agent_results.items())

    for i, (agent_id, result) in enumerate(agent_list):
        col = col1 if i % 2 == 0 else col2

        with col:
            status_icon = "✅" if result.get("status") == "success" else "❌"
            with st.expander(f"{result.get('emoji', '🤖')} {result.get('agent_name', agent_id)} {status_icon}", expanded=False):
                if result.get("status") == "success":
                    st.markdown(result.get("analysis", "No analysis available"))
                else:
                    st.error(result.get("analysis", "Analysis failed"))


def main():
    st.sidebar.title("Company Report Generator")

    # Check API keys
    if not FMP_API_KEY:
        st.sidebar.error("FMP API key not configured")
        st.error("Please configure your FMP_API_KEY in .env file or Streamlit secrets")
        return

    st.sidebar.success("FMP API: Configured")
    st.sidebar.info(f"Anthropic API: {'Configured' if ANTHROPIC_API_KEY else 'Not configured'}")
    st.sidebar.info(f"OpenAI API: {'Configured' if OPENAI_API_KEY else 'Not configured'}")

    # Ticker input
    symbol = st.sidebar.text_input("Enter Ticker Symbol", value="AAPL", max_chars=10).upper().strip()

    # Language selector
    language_options = {"English": "en", "Italiano": "it"}
    selected_language = st.sidebar.selectbox(
        "Report Language / Lingua del Report",
        options=list(language_options.keys()),
        index=0,
        help="Select the language for AI analysis and report labels"
    )
    language = language_options[selected_language]

    # Prior Analysis Integration
    st.sidebar.markdown("---")
    st.sidebar.markdown("##### Prior Analysis (Optional)")
    st.sidebar.caption("Upload or auto-detect Earnings & Annual Report analysis to enhance the report")

    use_prior_analysis = st.sidebar.checkbox(
        "Use prior analysis files",
        value=True,
        help="Auto-detect files from cloud folder or upload manually"
    )

    uploaded_earnings = None
    uploaded_annual = None
    uploaded_prior_report = None

    if use_prior_analysis:
        # Check for auto-detected files in OneDrive folders
        auto_files = find_prior_analysis_files(symbol)
        if auto_files["earnings"]:
            st.sidebar.success(f"✓ Found Earnings: {os.path.basename(auto_files['earnings'])}")
        if auto_files["annual_report"]:
            st.sidebar.success(f"✓ Found Annual Report: {os.path.basename(auto_files['annual_report'])}")
        if auto_files["prior_report"]:
            st.sidebar.success(f"✓ Found Prior Report: {os.path.basename(auto_files['prior_report'])}")

        # Manual upload (for Streamlit Cloud or override)
        with st.sidebar.expander("Upload files manually"):
            uploaded_earnings = st.file_uploader(
                "Earnings Analysis (.docx/.pdf)",
                type=["docx", "pdf"],
                key="earnings_upload"
            )
            uploaded_annual = st.file_uploader(
                "Annual Report Analysis (.docx/.pdf)",
                type=["docx", "pdf"],
                key="annual_upload"
            )
            uploaded_prior_report = st.file_uploader(
                "Prior Company Report (.docx/.pdf)",
                type=["docx", "pdf"],
                key="prior_report_upload"
            )

    # Additional context files (presentations, industry data, research, etc.)
    st.sidebar.markdown("##### Additional Context (Optional)")
    uploaded_additional = st.sidebar.file_uploader(
        "Upload presentations, industry data, research notes, etc.",
        type=["docx", "pdf"],
        accept_multiple_files=True,
        key="additional_context_upload",
        help="Upload any additional documents to incorporate into the AI analysis"
    )
    if uploaded_additional:
        st.sidebar.info(f"📎 {len(uploaded_additional)} additional file(s) loaded")

    # Manual analyst notes / questions
    st.sidebar.markdown("##### Notes & Questions (Optional)")
    user_notes = st.sidebar.text_area(
        "Add notes or questions you'd like answered in the report",
        value="",
        height=180,
        key="user_notes_questions",
        placeholder=(
            "Examples:\n"
            "- How does pricing power compare to peers?\n"
            "- What is the impact of FX on FY guidance?\n"
            "- Focus on segment X margin trajectory\n"
            "- Any insider selling concerns?"
        ),
        help="These notes/questions will be passed to every AI agent and explicitly addressed in the analysis."
    )
    if user_notes.strip():
        st.sidebar.info(f"📝 {len(user_notes.strip())} chars of analyst notes will be included")

    st.sidebar.markdown("---")
    generate_button = st.sidebar.button("Generate Report", type="primary", use_container_width=True)

    if generate_button and symbol:
        with st.spinner(f"Generating comprehensive report for {symbol}..."):
            progress_bar = st.progress(0)
            status_text = st.empty()

            try:
                # Fetch all data in PARALLEL for speed
                status_text.text("Fetching all data in parallel...")
                progress_bar.progress(10)

                # Define all data fetch tasks (pass language to AI functions)
                fetch_tasks = {
                    "business_overview": lambda: get_business_overview(symbol, language),
                    "revenue_data": lambda: get_revenue_segments(symbol, language),
                    "competitive_advantages": lambda: get_competitive_advantages(symbol, language),
                    "recent_highlights": lambda: get_recent_highlights(symbol, language),
                    "income_statement_analysis": lambda: get_income_statement_analysis(symbol, language),
                    "balance_sheet_analysis": lambda: get_balance_sheet_analysis(symbol, language),
                    "cash_flow_analysis": lambda: get_cash_flow_analysis(symbol, language),
                    "key_metrics": lambda: get_key_metrics_data(symbol),
                    "valuations": lambda: get_valuations(symbol),
                    "balance_sheet": lambda: get_balance_sheet_metrics(symbol),
                    "technical": lambda: get_technical_analysis(symbol),
                    "risks": lambda: get_risks(symbol, language),
                    "management_list": lambda: get_management(symbol),
                    "competition": lambda: get_competition(symbol),
                    "competitive_analysis": lambda: get_competitive_analysis_ai(symbol, language),
                }

                results = {}
                completed_count = 0
                total_tasks = len(fetch_tasks)

                # Execute all fetches in parallel
                with ThreadPoolExecutor(max_workers=10) as executor:
                    future_to_key = {executor.submit(func): key for key, func in fetch_tasks.items()}

                    for future in as_completed(future_to_key):
                        key = future_to_key[future]
                        try:
                            results[key] = future.result()
                        except Exception as e:
                            logger.error(f"Error fetching {key}: {e}")
                            results[key] = {} if key not in ["competitive_advantages", "recent_highlights", "risks"] else []

                        completed_count += 1
                        progress = int(10 + (completed_count / total_tasks) * 60)  # 10-70%
                        progress_bar.progress(progress)
                        status_text.text(f"Fetched {completed_count}/{total_tasks}: {key}...")

                # Unpack results
                business_overview = results.get("business_overview", {})
                revenue_data = results.get("revenue_data", {})
                competitive_advantages = results.get("competitive_advantages", [])
                recent_highlights = results.get("recent_highlights", [])
                income_statement_analysis = results.get("income_statement_analysis", {})
                balance_sheet_analysis = results.get("balance_sheet_analysis", {})
                cash_flow_analysis = results.get("cash_flow_analysis", {})
                key_metrics = results.get("key_metrics", {})
                valuations = results.get("valuations", {})
                balance_sheet = results.get("balance_sheet", {})
                technical = results.get("technical", {})
                risks = results.get("risks", [])
                management_list = results.get("management_list", [])
                competition = results.get("competition", [])
                competitive_analysis = results.get("competitive_analysis", {})

                # Wrap management in dict format expected by PDF generator
                management = {"key_executives": management_list if isinstance(management_list, list) else []}

                progress_bar.progress(75)

                # Build report data
                report_data = {
                    "symbol": symbol,
                    "generated_at": datetime.now().isoformat(),
                    "business_overview": business_overview,
                    "revenue_data": revenue_data,
                    "competitive_advantages": competitive_advantages,
                    "recent_highlights": recent_highlights,
                    "income_statement_analysis": income_statement_analysis,
                    "balance_sheet_analysis": balance_sheet_analysis,
                    "cash_flow_analysis": cash_flow_analysis,
                    "key_metrics": key_metrics,
                    "valuations": valuations,
                    "balance_sheet_metrics": balance_sheet,
                    "technical_analysis": technical,
                    "risks": risks,
                    "management": management,
                    "competition": competition,
                    "competitive_analysis": competitive_analysis,
                }

                try:
                    _overlay_sec_data(report_data, symbol)
                except Exception as _sec_err:
                    logger.warning(f"SEC overlay failed for {symbol}: {_sec_err}")

                status_text.text("Generating investment thesis...")
                progress_bar.progress(85)
                report_data["investment_thesis"] = get_investment_thesis(symbol, report_data, language)

                # Load prior analysis if enabled
                prior_analysis = {"earnings_analysis": "", "annual_report_analysis": "", "prior_report_analysis": "", "additional_context": ""}
                if use_prior_analysis:
                    status_text.text("Loading prior analysis files from OneDrive...")
                    uploaded_files = {
                        "earnings": uploaded_earnings,
                        "annual_report": uploaded_annual,
                        "prior_report": uploaded_prior_report
                    }
                    prior_analysis = load_prior_analysis(symbol, uploaded_files)
                    if prior_analysis["earnings_analysis"]:
                        logger.info(f"Using earnings analysis: {len(prior_analysis['earnings_analysis'])} chars")
                    if prior_analysis["annual_report_analysis"]:
                        logger.info(f"Using annual report analysis: {len(prior_analysis['annual_report_analysis'])} chars")
                    if prior_analysis["prior_report_analysis"]:
                        logger.info(f"Using prior report: {len(prior_analysis['prior_report_analysis'])} chars")

                # Load additional context files (presentations, industry data, etc.)
                if uploaded_additional:
                    status_text.text(f"Loading {len(uploaded_additional)} additional context file(s)...")
                    additional_texts = []
                    for uploaded_file in uploaded_additional:
                        try:
                            content = read_document(uploaded_file)
                            if content:
                                # Add file name as header for context
                                additional_texts.append(f"=== {uploaded_file.name} ===\n{content}")
                                logger.info(f"Loaded additional file: {uploaded_file.name} ({len(content)} chars)")
                        except Exception as e:
                            logger.error(f"Error reading {uploaded_file.name}: {e}")
                    prior_analysis["additional_context"] = "\n\n".join(additional_texts)
                    if prior_analysis["additional_context"]:
                        logger.info(f"Total additional context: {len(prior_analysis['additional_context'])} chars")

                # Run 10 specialized agents in parallel
                status_text.text("Running 10 AI agents in parallel...")
                progress_bar.progress(90)

                # Build company data for agents
                company_data_for_agents = {
                    "company_name": business_overview.get("company_name", symbol),
                    "industry": business_overview.get("industry", "N/A"),
                    "sector": business_overview.get("sector", "N/A"),
                    "market_cap": business_overview.get("market_cap", 0),
                    "price": business_overview.get("price", 0),
                    "revenue_growth_ttm": key_metrics.get("revenue_growth_ttm", "N/A"),
                    "gross_margin": key_metrics.get("gross_margin", "N/A"),
                    "operating_margin": key_metrics.get("operating_margin", "N/A"),
                    "net_margin": key_metrics.get("net_margin", "N/A"),
                    "roe": key_metrics.get("roe", "N/A"),
                    "roic": key_metrics.get("roic", "N/A"),
                    "pe_ratio": valuations.get("current", valuations).get("pe_ratio", "N/A"),
                    "ev_to_ebitda": valuations.get("current", valuations).get("ev_to_ebitda", "N/A"),
                    "debt_to_equity": balance_sheet.get("current", {}).get("debt_to_equity", "N/A"),
                    "beta": business_overview.get("beta", "N/A"),
                    "week_52_high": business_overview.get("week_52_high", "N/A"),
                    "week_52_low": business_overview.get("week_52_low", "N/A"),
                    "ytd_return": technical.get("price_data", {}).get("ytd_return", "N/A"),
                    "description": business_overview.get("description", "N/A"),
                    # Prior analysis for enhanced AI insights (20K chars each for deeper context)
                    "prior_earnings_analysis": prior_analysis.get("earnings_analysis", "")[:20000],
                    "prior_annual_report_analysis": prior_analysis.get("annual_report_analysis", "")[:20000],
                    "prior_company_report": prior_analysis.get("prior_report_analysis", "")[:20000],
                    "additional_context": prior_analysis.get("additional_context", "")[:30000],  # Extra space for presentations/research
                    "user_notes": user_notes.strip()[:8000] if user_notes else "",
                }

                agent_results = run_all_agents_parallel(symbol, company_data_for_agents, language=language)
                report_data["agent_analysis"] = agent_results

                # === PREMIUM OPUS DEEP DIVE (5 specialist sub-agents + synthesis) ===
                status_text.text("Running premium Opus deep dive (this is the slow part)…")
                progress_bar.progress(95)
                try:
                    company_data_for_agents["symbol"] = symbol
                    try:
                        filing_ctx = _build_latest_filing_context({**report_data, "symbol": symbol})
                    except Exception as _f_err:
                        logger.warning(f"latest 10-Q ingestion failed for {symbol}: {_f_err}")
                        filing_ctx = ""
                    try:
                        peer_ctx = _build_live_peer_metrics_context({**report_data, "symbol": symbol})
                    except Exception as _peer_err:
                        logger.warning(f"peer TTM enrichment failed for {symbol}: {_peer_err}")
                        peer_ctx = ""
                    _existing = company_data_for_agents.get("additional_context", "") or ""
                    _parts = [p for p in (filing_ctx, peer_ctx, _existing) if p]
                    if _parts:
                        company_data_for_agents["additional_context"] = "\n\n".join(_parts)[:30000]
                        logger.info(
                            f"Deep-dive context — 10-Q filing: {len(filing_ctx):,} chars, "
                            f"peer TTM: {len(peer_ctx):,} chars, "
                            f"uploaded: {len(_existing):,} chars"
                        )
                    deep_dive = run_opus_deep_dive(
                        symbol,
                        company_data_for_agents,
                        sonnet_agent_results=agent_results,
                        language=language,
                    )
                    report_data["deep_dive"] = deep_dive
                    _usage = deep_dive.get("token_usage", {}) or {}
                    if _usage:
                        logger.info(
                            f"Opus deep dive [{symbol}] token usage — "
                            f"input={_nz(_usage.get('input', 0)):,}  output={_nz(_usage.get('output', 0)):,}"
                        )
                    if deep_dive.get("status") == "skipped":
                        st.sidebar.warning("Opus deep dive skipped — ANTHROPIC_API_KEY missing.")
                    elif deep_dive.get("status") == "error":
                        st.sidebar.error("Opus deep dive failed (synthesis + all sub-agents).")
                    elif deep_dive.get("status") == "partial":
                        st.sidebar.warning("Opus deep dive partially completed — see report.")
                except Exception as _dd_err:
                    logger.error(f"Opus deep dive raised: {_dd_err}")
                    report_data["deep_dive"] = {"status": "error", "reason": str(_dd_err),
                                                "subagents": {}, "synthesis": {},
                                                "token_usage": {"input": 0, "output": 0}}

                # Store prior analysis in report_data for PDF section
                report_data["prior_analysis"] = prior_analysis

                # Store language in report_data
                report_data["language"] = language

                progress_bar.progress(100)
                status_text.empty()
                progress_bar.empty()

                # Store in session state
                st.session_state.report_data = report_data

            except Exception as e:
                st.error(f"Error generating report: {str(e)}")
                import traceback
                st.code(traceback.format_exc())
                return

    # Display report if available
    if "report_data" in st.session_state:
        report_data = st.session_state.report_data
        overview = report_data.get("business_overview", {})

        if "error" in overview:
            st.error(overview["error"])
            return

        # Logo at top center
        col_logo1, col_logo2, col_logo3 = st.columns([1, 2, 1])
        with col_logo2:
            try:
                st.image("company_logo.png", use_container_width=True)
            except (FileNotFoundError, IOError, OSError) as e:
                pass  # Skip if logo not found - this is expected in some deployments

        st.markdown("---")

        # Header
        col1, col2 = st.columns([3, 1])
        with col1:
            st.title(f"{overview.get('company_name', 'N/A')} ({report_data['symbol']})")
            st.caption(f"Generated: {datetime.now().strftime('%B %d, %Y at %I:%M %p')}")

        with col2:
            try:
                date_str = datetime.now().strftime('%Y%m%d')

                report_language = report_data.get("language", "en")

                pptx_buffer = generate_pptx_report(report_data)
                st.download_button(
                    label="Download PowerPoint",
                    data=pptx_buffer,
                    file_name=f"{report_data['symbol']}_Company_Report_{date_str}.pptx",
                    mime="application/vnd.openxmlformats-officedocument.presentationml.presentation",
                    type="primary"
                )

                word_buffer = generate_word_report(report_data, report_language)
                st.download_button(
                    label="Download Word",
                    data=word_buffer,
                    file_name=f"{report_data['symbol']}_Company_Report_{date_str}.docx",
                    mime="application/vnd.openxmlformats-officedocument.wordprocessingml.document"
                )

                if st.button("📧 Email Reports"):
                    with st.spinner("Sending email with PowerPoint and Word..."):
                        pptx_buffer.seek(0)
                        word_buffer.seek(0)
                        success, message = send_report_email(
                            pptx_buffer,
                            word_buffer,
                            report_data['symbol'],
                            "daquinn@targetedequityconsulting.com"
                        )
                        if success:
                            st.success(message)
                        else:
                            st.error(message)
            except Exception as e:
                import traceback
                logger.error(f"Report export failed: {e}\n{traceback.format_exc()}")
                st.error(f"Error generating reports: {e}")
                st.code(traceback.format_exc())

        st.divider()

        # Display all sections
        display_company_details(overview)
        st.divider()

        display_business_overview(overview)
        st.divider()

        display_revenue_segments(report_data.get("revenue_data", {}))
        st.divider()

        display_recent_highlights(report_data.get("recent_highlights", []))
        st.divider()

        display_competitive_advantages(report_data)
        st.divider()

        display_key_metrics(report_data.get("key_metrics", {}))
        st.divider()

        display_valuations(report_data.get("valuations", {}))
        st.divider()

        display_balance_sheet(report_data.get("balance_sheet_metrics", {}))
        st.divider()

        display_technical_analysis(report_data.get("technical_analysis", {}))
        st.divider()

        display_risks(report_data.get("risks", {}))
        st.divider()

        display_management(report_data.get("management", {}))
        st.divider()

        display_competitive_analysis(report_data.get("competitive_analysis", {}))
        st.divider()

        display_investment_thesis(report_data.get("investment_thesis", {}))

        # Premium Opus deep dive (rendered prominently — flagship section)
        if report_data.get("deep_dive"):
            st.divider()
            display_deep_dive(report_data.get("deep_dive", {}))

        # Display Multi-Agent Analysis
        if report_data.get("agent_analysis"):
            st.divider()
            display_multi_agent_analysis(report_data.get("agent_analysis", {}))

    else:
        st.info("Enter a ticker symbol and click 'Generate Report' to get started.")

        st.markdown("""
        ### Features (Same as Original)
        - **Section 1**: Company Details (price, market cap, 52W range)
        - **Section 2**: Business Overview (AI-enhanced from annual reports)
        - **Section 3**: Competitive Landscape (competitors, moats, market dynamics)
        - **Section 4**: Risks and Red Flags (AI-powered)
        - **Section 5**: Revenue and Margins
        - **Section 6**: Highlights from Recent Quarters (AI analysis)
        - **Section 7**: Key Metrics (5yr, 3yr, TTM, estimates)
        - **Section 8**: Valuations with 10-year history
        - **Section 9**: Balance Sheet / Credit Metrics (10-year history)
        - **Section 10**: Technical Analysis (SMAs, RSI, MACD, Bollinger, etc.)
        - **Section 11**: Management with insider trading
        - **Investment Thesis**: AI-generated bull/bear cases
        - **PDF Export**: Same format as original
        """)


if __name__ == "__main__":
    main()
