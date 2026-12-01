import json
import subprocess
import sys
import time
from pathlib import Path

rodada = int(sys.argv[1])
rotulo = sys.argv[2]
arquivo_local = sys.argv[3]
tamanho_bytes = int(sys.argv[4])

pasta_log = Path(f"evidencias/parte2/e3-{rotulo}")
pasta_log.mkdir(parents=True, exist_ok=True)

compose = [
    "sudo", "docker-compose",
    "-f", "docker-compose.yml",
    "-f", "compose.8-nos.yml",
    "--profile", "storage",
    "exec", "-T", "controller",
]

caminho_remoto = f"/e3-{rotulo}-r{rodada}.bin"

inicio = time.perf_counter()

processo = subprocess.run(
    compose + [
        "python", "-m", "client",
        "--controller", "http://controller:8000",
        "put", caminho_remoto, arquivo_local,
    ],
    text=True,
    capture_output=True,
)

tempo_total = time.perf_counter() - inicio
sucesso = processo.returncode == 0

resultado = {
    "experimento": "E3",
    "rotulo": rotulo,
    "arquivo_local": arquivo_local,
    "tamanho_bytes": tamanho_bytes,
    "rodada": rodada,
    "sucesso": sucesso,
    "codigo": processo.returncode,
    "tempo_total_s": round(tempo_total, 6),
    "vazao_mib_s": round(
        tamanho_bytes / 1024 / 1024 / tempo_total, 6
    ) if sucesso else None,
    "stdout": processo.stdout,
    "stderr": processo.stderr,
}

saida = pasta_log / f"rodada-{rodada}.json"
saida.write_text(json.dumps(resultado, indent=2, ensure_ascii=False))
print(json.dumps(resultado, indent=2, ensure_ascii=False))
