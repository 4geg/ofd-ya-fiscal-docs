APP_NAME = "ofd-ya-fiscal-docs"
APP_DISPLAY_NAME = "РћР¤Р”-РЇ вЂ” С„РёСЃРєР°Р»СЊРЅС‹Рµ РґРѕРєСѓРјРµРЅС‚С‹"
DATA_DIR_NAME = "YaOFD_Fiscal_Docs"  # stable since 1.0.0; preserves profiles/results
PROJECT_SLUG = "ofd-ya-fiscal-docs"
VERSION = "1.6.3"
AUTHOR = "4geg"
HOST = "127.0.0.1"
PORT = 4884  # separate from First OFD (4784вЂ“4803)
WEB_URL = f"http://{HOST}:{PORT}"
# GitHub Actions embeds its actual checkout repository before building the EXE.
# Local builds stay unconfigured until the separate repository exists.
RELEASE_REPOSITORY = ""
