import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

pasta = Path(sys.argv[1])
arquivo = "/funcional-100mb-QF0RTT.bin"
hash_esperado = "9e793efb1b7dbbafca581258d294fe3c5634f411ee9b1d76fe306ec444389cb8"
compose = ["sudo", "docker-compose", "--profile", "storage"]
api = "http://127.0.0.1:8000"
stat = "/files/stat?" + urlencode({"path": arquivo})


def consultar(rota):
    with urlopen(api + rota, timeout=3) as resposta:
        return json.load(resposta)


def amostra():
    nos = {n["node_id"]: n["status"] for n in consultar("/status")["nodes"]}
    dados = consultar(stat)
    chunks = dados["chunks"]

    if len(chunks) != 24 or dados["file_hash"] != hash_esperado:
        raise ValueError("O arquivo observado mudou.")

    copias = [
        {
            replica["disk_id"].split("/")[0]
            for replica in chunk["replicas"]
            if replica["state"] == "ok"
        }
        for chunk in chunks
    ]
    vivos = {no for no in nos if nos[no] == "alive" and no != "node1"}
    minimo = min(len(copia & vivos) for copia in copias)
    return nos, copias, minimo, dados


nos, copias, _, _ = amostra()
if sum(estado == "alive" for estado in nos.values()) != 8 or any(
    copia != {"node1", "node3", "node4"} for copia in copias
):
    sys.exit("Estado inicial mudou. Colete uma nova linha de base.")

subprocess.run(["sudo", "-v"], check=True)

with (pasta / "queda.jsonl").open("x", buffering=1) as log:
    inicio = time.monotonic()

    def registrar(evento, **campos):
        linha = dict(
            evento=evento,
            utc=datetime.now(timezone.utc).isoformat(),
            segundos=round(time.monotonic() - inicio, 3),
            **campos,
        )
        print(json.dumps(linha, ensure_ascii=False), file=log)
        return linha["segundos"]

    try:
        registrar("envio_do_comando_de_parada")
        subprocess.run(compose + ["kill", "-s", "SIGKILL", "node1"], check=True)
        registrar("parada_confirmada")

        deteccao = None
        recuperacao = None

        while time.monotonic() - inicio < 180:
            nos, _, minimo, dados = amostra()
            t = registrar("amostra", node1=nos["node1"], minimo_fora_do_node1=minimo)

            if deteccao is None and nos["node1"] == "dead":
                deteccao = t

            if recuperacao is None and minimo >= 3:
                recuperacao = t

            if deteccao is not None and recuperacao is not None and minimo >= 3:
                (pasta / "stat-recuperado.json").write_text(json.dumps(dados, indent=2))
                break

            time.sleep(0.5)
        else:
            raise RuntimeError("Limite de 180 s atingido. Consulte queda.jsonl.")

        print(f"Primeira observação de node1 dead: {deteccao:.3f} s")
        print(f"Primeira observação de 3 réplicas saudáveis por chunk: {recuperacao:.3f} s")

        exec_cli = compose + ["exec", "-T", "controller"]
        destino = "/tmp/queda-" + pasta.name + ".bin"

        subprocess.run(
            exec_cli + [
                "python", "-m", "client", "--controller", "http://controller:8000",
                "get", arquivo, destino,
            ],
            check=True,
        )
        try:
            subprocess.run(
                exec_cli + ["sha256sum", "--check"],
                input=f"{hash_esperado}  {destino}\n",
                text=True,
                check=True,
            )
            registrar("download_com_node1_parado", sha256=hash_esperado)
        finally:
            subprocess.run(exec_cli + ["rm", "-f", destino], check=True)
    finally:
        subprocess.run(compose + ["start", "node1"], check=True)
        registrar("comando_de_reinicio_concluido")
