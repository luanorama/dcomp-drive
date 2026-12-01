import concurrent.futures
import json
import subprocess
import sys
import time
from pathlib import Path

rodada = int(sys.argv[1])
clientes = int(sys.argv[3])
nos = sys.argv[2]
arquivo_local = "/app/.e1-10MB.bin"
pasta_log = Path(f"evidencias/parte2/e2-{nos}-nos-c{clientes}")
pasta_log.mkdir(parents=True, exist_ok=True)

compose = [
    "sudo", "docker-compose",
    "-f", "docker-compose.yml",
    "-f", "compose.8-nos.yml",
    "--profile", "storage",
    "exec", "-T", "controller",
]

def executar(cliente):
    caminho = f"/e2-{nos}-nos-r{rodada}-cliente{cliente}.bin"
    inicio = time.perf_counter()

    processo = subprocess.run(
        compose + [
            "python", "-m", "client",
            "--controller", "http://controller:8000",
            "put", caminho, arquivo_local,
        ],
        text=True,
        capture_output=True,
    )

    fim = time.perf_counter()
    return {
        "cliente": cliente,
        "caminho": caminho,
        "ok": processo.returncode == 0,
        "codigo": processo.returncode,
        "tempo_s": round(fim - inicio, 6),
        "stdout": processo.stdout,
        "stderr": processo.stderr,
    }

inicio_rodada = time.perf_counter()

with concurrent.futures.ThreadPoolExecutor(max_workers=clientes) as executor:
    resultados = list(executor.map(executar, range(1, clientes + 1)))

fim_rodada = time.perf_counter()
tempo_total = fim_rodada - inicio_rodada
sucessos = sum(resultado["ok"] for resultado in resultados)

registro = {
    "experimento": "E2",
    "nos": int(nos),
    "clientes": clientes,
    "arquivo_bytes": 10_000_000,
    "rodada": rodada,
    "sucessos": sucessos,
    "tempo_total_s": round(tempo_total, 6),
    "vazao_agregada_mib_s": round(
        sucessos * 10_000_000 / 1024 / 1024 / tempo_total, 6
    ),
    "resultados": resultados,
}

saida = pasta_log / f"rodada-{rodada}.json"
saida.write_text(json.dumps(registro, indent=2, ensure_ascii=False))
print(json.dumps(registro, indent=2, ensure_ascii=False))
