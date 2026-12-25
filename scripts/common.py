"""Cấu hình Spark local chung cho bốn bài thực hành ADM."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
JAVA_SOURCE = ROOT / 'scripts' / 'java' / 'adm' / 'NoWinutilsFileSystem.java'
FS_JAR = ROOT / 'build' / 'nowinutils.jar'

# Windows dùng cp1252 khi chuyển output vào file (python ... > log.txt), in tiếng Việt sẽ lỗi.
sys.stdout.reconfigure(encoding='utf-8')


def _jdk_tool(name: str) -> str:
    """Tìm javac/jar trong JAVA_HOME trước, sau đó mới tới PATH."""
    home = os.environ.get('JAVA_HOME')
    if home and (Path(home) / 'bin' / f'{name}.exe').exists():
        return str(Path(home) / 'bin' / f'{name}.exe')
    found = shutil.which(name)
    if not found:
        raise SystemExit(f'Không tìm thấy {name}. Cần JDK 17 (không phải JRE) và biến JAVA_HOME.')
    return found


def build_fs_jar() -> Path:
    """Biên dịch NoWinutilsFileSystem.java một lần; chỉ làm lại khi mã nguồn mới hơn jar."""
    if FS_JAR.exists() and FS_JAR.stat().st_mtime >= JAVA_SOURCE.stat().st_mtime:
        return FS_JAR
    import pyspark
    hadoop_api = next((Path(pyspark.__file__).parent / 'jars').glob('hadoop-client-api-*.jar'))
    FS_JAR.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=FS_JAR.parent) as tmp:
        classes, jar = Path(tmp) / 'classes', Path(tmp) / FS_JAR.name
        subprocess.run([_jdk_tool('javac'), '-encoding', 'UTF-8', '--release', '17',
                        '-cp', str(hadoop_api), '-d', str(classes), str(JAVA_SOURCE)], check=True)
        subprocess.run([_jdk_tool('jar'), 'cf', str(jar), '-C', str(classes), '.'], check=True)
        os.replace(jar, FS_JAR)
    return FS_JAR


def needs_winutils_workaround() -> bool:
    """True trên Windows khi chưa cài winutils.exe; Linux/WSL2 giữ nguyên cấu hình gốc."""
    home = os.environ.get('HADOOP_HOME')
    has_winutils = bool(home) and (Path(home) / 'bin' / 'winutils.exe').exists()
    return os.name == 'nt' and not has_winutils


def spark_session(name: str) -> SparkSession:
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    builder = (SparkSession.builder.appName(name)
               .master('local[2]')
               .config('spark.sql.shuffle.partitions', '4')
               .config('spark.default.parallelism', '2')
               .config('spark.driver.memory', '2g')
               .config('spark.sql.session.timeZone', 'UTC'))
    if needs_winutils_workaround():
        builder = (builder
                   .config('spark.driver.extraClassPath', str(build_fs_jar()))
                   .config('spark.hadoop.fs.file.impl', 'adm.NoWinutilsFileSystem')
                   # Checkpoint mặc định đi qua FileContext (lại cần winutils), nên chuyển sang
                   # bản dựa trên FileSystem để dùng cùng lớp ở trên.
                   .config('spark.sql.streaming.checkpointFileManagerClass',
                           'org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager'))
    return builder.getOrCreate()


def ensure_dirs():
    for d in ('data/raw', 'lake', 'reports', 'models'):
        (ROOT / d).mkdir(parents=True, exist_ok=True)
