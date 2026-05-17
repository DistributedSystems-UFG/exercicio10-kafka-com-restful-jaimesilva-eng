import requests
import const


def get_base_url():
    return const.REST_BASE_URL.rstrip("/")


def consultar_health():
    url = f"{get_base_url()}/health"

    response = requests.get(url, timeout=5)
    print("\nStatus do serviço:")
    print(response.json())
    print()


def consultar_ultima_media():
    sensor_id = input("Informe o ID do sensor: ").strip()

    url = f"{get_base_url()}/latest/{sensor_id}"

    response = requests.get(url, timeout=5)

    if response.status_code == 404:
        print("\nNenhum dado encontrado para esse sensor.\n")
        return

    response.raise_for_status()
    data = response.json()

    print("\nÚltima média:")
    print(f"Sensor: {data['sensor_id']}")
    print(f"Média: {data['average']}")
    print(f"Timestamp: {data['timestamp']}")
    print()


def consultar_historico():
    sensor_id = input("Informe o ID do sensor: ").strip()

    url = f"{get_base_url()}/history/{sensor_id}"

    response = requests.get(url, timeout=5)
    response.raise_for_status()

    data = response.json()

    print("\nHistórico de médias:")

    if data["total"] == 0:
        print("Nenhum registro encontrado.\n")
        return

    for item in data["records"]:
        print(
            f"Sensor: {item['sensor_id']} | "
            f"Média: {item['average']} | "
            f"Timestamp: {item['timestamp']}"
        )

    print()


def listar_sensores():
    url = f"{get_base_url()}/sensors"

    response = requests.get(url, timeout=5)
    response.raise_for_status()

    data = response.json()

    print("\nSensores cadastrados:")

    if data["total"] == 0:
        print("Nenhum sensor encontrado.\n")
        return

    for sensor in data["sensors"]:
        print(f"- {sensor}")

    print()


def main():
    while True:
        print("==== Cliente REST - Consulta de Temperatura ====")
        print("1 - Verificar status do serviço")
        print("2 - Consultar última média de um sensor")
        print("3 - Consultar histórico de médias de um sensor")
        print("4 - Listar sensores cadastrados")
        print("0 - Sair")

        opcao = input("Escolha uma opção: ").strip()

        try:
            if opcao == "1":
                consultar_health()
            elif opcao == "2":
                consultar_ultima_media()
            elif opcao == "3":
                consultar_historico()
            elif opcao == "4":
                listar_sensores()
            elif opcao == "0":
                print("Encerrando cliente.")
                break
            else:
                print("Opção inválida.\n")

        except requests.exceptions.ConnectionError:
            print("\nErro: não foi possível conectar ao serviço REST.\n")
        except requests.exceptions.Timeout:
            print("\nErro: tempo limite excedido ao consultar o serviço REST.\n")
        except requests.exceptions.HTTPError as e:
            print(f"\nErro HTTP: {e}\n")


if __name__ == "__main__":
    main()
