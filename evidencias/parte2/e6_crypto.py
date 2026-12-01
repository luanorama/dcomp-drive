import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

rodada = int(sys.argv[1])
replicas = int(sys.argv[2])
arquivo_bytes = 10_000_000
arquivo_local = "/app/.e1-10MB.bin"
caminho = f"/e6-enc-n{replicas}-r{rodada}.bin"
destino = f"/app/.e5-download-n{replicas}-r{rodada}.bin"
hash_esperado = "b8accc8487f8ca4badc228b5b1031644919a1bfea3bfb073cd0195f7e24db858"

pasta = Path(f"evidencias/parte2/e6-enc-n{replicas}")
pasta.mkdir(parents=True, exist_ok=True)

compose = [
    "sudo", "docker-compose",
    "-f", "docker-compose.yml",
    "-f", "compose.8-nos.yml",
    "--profile", "storage",
    "exec", "-T", "controller",
]

def cli(*argumentos):
    return subprocess.run(
        compose + [
            "python", "-m", "client",
            "--controller", "http://controller:8000",
            *argumentos,
        ],
        text=True,
        capture_output=True,
    )

def status():
    with urlopen("http://127.0.0.1:8000/status", timeout=5) as resposta:
        return json.load(resposta)

def uso_total(dados):
    return sum(
        disco["used_bytes"]
        for no in dados["nodes"]
        for disco in no.get("disks", [])
    )

antes = status()
inicio_escrita = time.perf_counter()

escrita = cli(
    "put", caminho, arquivo_local,
    "--replicas", str(replicas),
)

tempo_escrita = time.perf_counter() - inicio_escrita
depois_escrita = status()

inicio_leitura = time.perf_counter()

leitura = cli("get", caminho, destino)

tempo_leitura = time.perf_counter() - inicio_leitura

hash_check = subprocess.run(
    compose + ["sha256sum", destino],
    text=True,
    capture_output=True,
)

stat = cli("stat", caminho)

resultado = {
    "experimento": "E6",
    "replicas_solicitadas": replicas,
    "rodada": rodada,
    "escrita_ok": escrita.returncode == 0,
    "leitura_ok": leitura.returncode == 0,
    "tempo_escrita_s": round(tempo_escrita, 6),
    "tempo_leitura_s": round(tempo_leitura, 6),
    "vazao_escrita_mib_s": round(
        arquivo_bytes / 1024 / 1024 / tempo_escrita, 6
    ) if escrita.returncode == 0 else None,
    "vazao_leitura_mib_s": round(
        arquivo_bytes / 1024 / 1024 / tempo_leitura, 6
    ) if leitura.returncode == 0 else None,
    "hash_esperado": hash_esperado,
    "hash_observado": hash_check.stdout.strip(),
    "hash_ok": hash_esperado in hash_check.stdout,
    "espaco_usado_antes_bytes": uso_total(antes),
    "espaco_usado_depois_escrita_bytes": uso_total(depois_escrita),
    "aumento_espaco_bytes": uso_total(depois_escrita) - uso_total(antes),
    "stat": stat.stdout,
    "erros": {
        "escrita": escrita.stderr,
        "leitura": leitura.stderr,
        "hash": hash_check.stderr,
    },
}

saida = pasta / f"rodada-{rodada}.json"
saida.write_text(json.dumps(resultado, indent=2, ensure_ascii=False))
print(json.dumps(resultado, indent=2, ensure_ascii=False))
