import concurrent.futures
import json
import subprocess
import sys
import time
from pathlib import Path

quantidade = int(sys.argv[1])
arquivo_local = "/app/.e4-1KB.bin"
pasta = Path(f"evidencias/parte2/e4-{quantidade}")
pasta.mkdir(parents=True, exist_ok=True)

compose = [
    "sudo", "docker-compose",
    "-f", "docker-compose.yml",
    "-f", "compose.8-nos.yml",
    "--profile", "storage",
    "exec", "-T", "controller",
]

diretorio = f"/e4-{quantidade}-arquivos"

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

def enviar(indice):
    caminho = f"{diretorio}/arquivo-{indice:06d}.bin"
    inicio = time.perf_counter()
    processo = cli("put", caminho, arquivo_local)
    return {
        "indice": indice,
        "caminho": caminho,
        "ok": processo.returncode == 0,
        "tempo_s": time.perf_counter() - inicio,
        "stdout": processo.stdout,
        "stderr": processo.stderr,
    }

inicio_total = time.perf_counter()
criacao = cli("mkdir", diretorio)

with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
    resultados = list(executor.map(enviar, range(1, quantidade + 1)))

fim_upload = time.perf_counter()

inicio_ls = time.perf_counter()
listagem = cli("ls", diretorio)
tempo_listagem = time.perf_counter() - inicio_ls

arquivo_consulta = f"{diretorio}/arquivo-000001.bin"
inicio_stat = time.perf_counter()
stat = cli("stat", arquivo_consulta)
tempo_stat = time.perf_counter() - inicio_stat

memoria = subprocess.run(
    [
        "sudo", "docker", "stats",
        "--no-stream",
        "--format", "{{.Name}} {{.MemUsage}} {{.CPUPerc}}",
        "dcomp-drive-controller-1",
    ],
    text=True,
    capture_output=True,
)

sucessos = sum(resultado["ok"] for resultado in resultados)

registro = {
    "experimento": "E4",
    "quantidade_arquivos": quantidade,
    "tamanho_arquivo_bytes": Path(".e4-1KB.bin").stat().st_size,
    "sucessos": sucessos,
    "falhas": quantidade - sucessos,
    "tempo_total_s": fim_upload - inicio_total,
    "tempo_upload_s": fim_upload - criacao.args[0] if False else fim_upload - inicio_total,
    "tempo_listagem_s": tempo_listagem,
    "tempo_stat_s": tempo_stat,
    "memoria_controlador": memoria.stdout.strip(),
    "saida_listagem": listagem.stdout,
    "saida_stat": stat.stdout,
    "erros": [
        resultado for resultado in resultados if not resultado["ok"]
    ],
}

saida = pasta / "resultado.json"
saida.write_text(json.dumps(registro, indent=2, ensure_ascii=False))

print(json.dumps({
    "experimento": "E4",
    "quantidade_arquivos": quantidade,
    "sucessos": sucessos,
    "falhas": quantidade - sucessos,
    "tempo_total_s": round(fim_upload - inicio_total, 3),
    "tempo_listagem_s": round(tempo_listagem, 3),
    "tempo_stat_s": round(tempo_stat, 3),
    "memoria_controlador": memoria.stdout.strip(),
    "arquivo_resultado": str(saida),
}, indent=2, ensure_ascii=False))
