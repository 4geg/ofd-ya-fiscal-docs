import py_compile
import subprocess
import tempfile
import re
from pathlib import Path
root = Path(__file__).resolve().parents[1]
for name in ['main.py', 'ofd_app.py', 'config_store.py', 'version.py']:
    py_compile.compile(str(root/name), doraise=True)
source=(root/'ofd_app.py').read_text(encoding='utf-8')
scripts=re.findall(r'<script>(.*?)</script>',source,re.S)
assert len(scripts)==2, 'Check both the original-document page and main UI'
with tempfile.TemporaryDirectory(prefix='ofd-ya-js-') as folder:
    for index,script in enumerate(scripts):
        path=Path(folder)/f'ui-{index}.js'
        path.write_text(script, encoding='utf-8')
        subprocess.run(['node','--check',str(path)],check=True)
print('Python and JavaScript syntax OK')
