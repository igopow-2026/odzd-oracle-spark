# ODZD — Analiza sprzedaży w Oracle SQL i Apache Spark

Porównujemy sprzedaż miesięczną oraz rankingi TOP 10 produktów i klientów w Oracle SQL i PySpark. Oba warianty uruchomisz w jednym notatniku.

**Po laboratoriach** skorzystaj z Oracle z L1, sterownika z L4 i obrazu Spark z L5. Z tego obrazu utworzysz osobny kontener `odzd-jupyter` na porcie `8890`. Jupyter z L5, klaster Spark, MongoDB i Neo4j mogą pozostać wyłączone. Spark działa lokalnie w kontenerze projektu.

Przy pierwszym uruchomieniu wykonaj kroki 1–4. Przy kolejnym przejdź do kroku 5. Na końcu przekaż zespołowi **wykonany notatnik, katalog jednej pełnej serii wyników i opis komputera**. [Opis projektu](OPIS_PROJEKTU.md) wyjaśnia raporty, metodę pomiaru i wymagania do sprawozdania.

## 1. Sprawdź środowisko po laboratoriach

1. Pobierz cały pakiet. Jeśli masz ZIP, rozpakuj go na dysk lokalny. Uruchom Docker Desktop w trybie kontenerów Linux. Otwórz PowerShell w folderze z `PROJEKT_ODZD.ipynb` i `README.md`. Sprawdź kontenery, obraz i sterownik.

   ```powershell
   docker ps -a
   docker image inspect bd-lab-spark-mongo:4.2.0 --format '{{.Id}}'
   Get-Item -LiteralPath 'C:\BD-LAB\drivers\ojdbc11.jar'
   ```

   Oczekuj kontenera `bd-lab-oracle`, identyfikatora obrazu `sha256:…` i pliku `ojdbc11.jar`. Jeśli sterownik leży gdzie indziej, zmień ścieżkę tutaj i w kroku 2. Jeśli brakuje któregoś elementu, przejdź do [uzupełniania środowiska](#braki-po-laboratoriach). **Nie resetuj bazy z L1.**

2. Uruchom Oracle, jeśli jest zatrzymany. Przy stanie `starting` powtarzaj tylko drugie polecenie, aż pojawi się `healthy`.

   ```powershell
   docker start bd-lab-oracle
   docker inspect --format '{{.State.Health.Status}}' bd-lab-oracle
   ```

3. Sprawdź sieć `bd-lab-spark`. Poniższy blok tworzy ją i podłącza Oracle tylko w razie potrzeby.

   ```powershell
   if ('bd-lab-spark' -notin (docker network ls --format '{{.Name}}')) {
       docker network create bd-lab-spark
   }
   $oracleNetworks = docker inspect --format '{{json .NetworkSettings.Networks}}' bd-lab-oracle | ConvertFrom-Json
   if (-not $oracleNetworks.'bd-lab-spark') {
       docker network connect --alias bd-lab-oracle bd-lab-spark bd-lab-oracle
   }
   ```

## 2. Uruchom JupyterLab

1. Sprawdź, czy jesteś w katalogu pakietu. Polecenie ma pokazać pięć plików. Jeśli po wykonaniu kroków z L1 nadal jesteś w `C:\BD-LAB`, otwórz PowerShell w folderze z notatnikiem.

   ```powershell
   Get-Item -LiteralPath '.\PROJEKT_ODZD.ipynb', '.\requirements.txt', '.\dane.py', '.\raporty.py', '.\sql\schemat.sql'
   ```

2. Utwórz kontener projektu **tylko raz**. Połączony z nim folder i plik sterownika muszą pozostać na dysku w tych samych miejscach. Kopiuj całe bloki poleceń, zachowując znaki na końcach wierszy. Jeśli port `8890` jest zajęty, użyj np. `8891` w jego miejsce w poleceniu i w przeglądarce.

   ```powershell
   $packagePath = (Get-Item -LiteralPath '.\PROJEKT_ODZD.ipynb' -ErrorAction Stop).DirectoryName
   $driverPath = (Resolve-Path -LiteralPath 'C:\BD-LAB\drivers\ojdbc11.jar' -ErrorAction Stop).Path
   docker run -d --name odzd-jupyter --network bd-lab-spark `
       -p 127.0.0.1:8890:8888 `
       --mount "type=bind,source=$packagePath,target=/opt/spark/work-dir/projekt" `
       --mount "type=bind,source=$driverPath,target=/opt/spark/jars/ojdbc11.jar,readonly" `
       bd-lab-spark-mongo:4.2.0 sleep infinity
   ```

3. Zainstaluj biblioteki w kontenerze. Ten krok wymaga internetu. Przed przejściem dalej poczekaj na zakończenie instalacji bez błędów i komunikat `No broken requirements found.`

   ```powershell
   docker exec odzd-jupyter python3 -m pip install -r /opt/spark/work-dir/projekt/requirements.txt
   docker exec odzd-jupyter python3 -m pip check
   ```

4. Uruchom serwer Jupyter i sprawdź adres z tokenem.

   ```powershell
   docker exec -d `
       -e PYTHONPATH=/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip `
       -e PYSPARK_PYTHON=/usr/bin/python3 odzd-jupyter `
       jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root `
       --ServerApp.root_dir=/opt/spark/work-dir/projekt --ServerApp.port_retries=0

   docker exec odzd-jupyter jupyter server list
   ```

   Otwórz [JupyterLab na porcie 8890](http://localhost:8890/lab). W polu logowania wklej samą wartość po `token=` z wyniku `jupyter server list`. Adres z portem `8888` dotyczy wnętrza kontenera. Jeśli lista jest pusta, odczekaj kilka sekund i powtórz tylko ostatnie polecenie. Zachowaj token dla siebie.

## 3. Sprawdź działanie obu wariantów

**Uwaga na dane.** Sekcje 2 i 3 notatnika zastępują zawartość czterech tabel projektu `ODZD_*` w schemacie `BD_LAB`. Inne tabele z laboratoriów pozostają bez zmian. Korzystaj z jednego notatnika naraz.

1. Otwórz `PROJEKT_ODZD.ipynb` w JupyterLab. Domyślne skale to 10 tys. i 100 tys. pozycji. Jeśli sprzęt pozwala na pomiar miliona, przed startem ustaw `SCALES = (10_000, 100_000, 1_000_000)` w pierwszej komórce kodu.
2. Wykonaj sekcję 1 przez **Shift+Enter**. W polu hasła podaj hasło `BD_LAB` z L1 (B2) i zatwierdź Enterem. Sprawdź, czy Spark ma wersję `4.2.0` i tryb `local[2]`.
3. Uruchom sekcję 2. Tabele i indeksy powstaną automatycznie. Po wcześniejszej serii z milionem pozycji wczytywanie próbki może zająć kilka minut. Oczekuj **trzech komunikatów `zgodny wynik`**, po 3000 groszy w styczniu i lutym 2025 r. i dwóch remisów rozstrzygniętych niższym identyfikatorem. W przypadku błędu zatrzymaj się przed pomiarami.

## 4. Wykonaj pomiary i przekaż wyniki

1. Uruchom sekcję 3. Poczekaj na potwierdzenie zgodności dla każdej skali i ścieżkę `wyniki/<data_i_czas>`. Następnie wykonaj sekcję 4. Notatnik sam tworzy zestawienia i wykresy.
2. Otwórz wskazany podfolder `wyniki` na dysku, obok notatnika. Sprawdź kompletność jednej serii. Liczby w tabeli pomijają nagłówki CSV.

   | Zawartość | 10 tys. i 100 tys. | Dodatkowo 1 mln |
   | --- | ---: | ---: |
   | `pomiary.csv` | 72 wiersze, w tym 12 rozgrzewek | 108 wierszy, w tym 18 rozgrzewek |
   | `podsumowanie.csv` | 12 wierszy | 18 wierszy |
   | `dane_<liczba_pozycji>.zip` po 4 pliki CSV | 2 archiwa | 3 archiwa |
   | `srodowisko.json` oraz wykresy PNG | 1 JSON i 3 PNG | 1 JSON i 3 PNG |

3. Sprawdź, czy `liczba_pomiarow` w każdym wierszu podsumowania wynosi 5. Wykonaj sekcję 5, żeby zamknąć sesje. Zapisz notatnik wraz z wynikami przez **Ctrl+S**.
4. Przekaż zespołowi ten notatnik i cały katalog sprawdzonej serii, łącznie z ZIP-ami. Dopisz model CPU, RAM, wersję systemu i zasoby dostępne dla kontenerów. Poniższe polecenia podają też wersję Docker Engine. Wersję Docker Desktop odczytaj w aplikacji.

   ```powershell
   docker info --format 'Docker Engine {{.ServerVersion}}, CPU {{.NCPU}}, RAM (bajty) {{.MemTotal}}'
   Get-CimInstance Win32_Processor | Select-Object Name
   Get-CimInstance Win32_OperatingSystem | Select-Object Caption, Version, @{Name='RAM_GiB'; Expression={[math]::Round($_.TotalVisibleMemorySize / 1MB, 1)}}
   ```

## 5. Wróć do projektu po przerwie

Po ponownym włączeniu Docker Desktop uruchom istniejące kontenery i poczekaj na `healthy`.

```powershell
docker start bd-lab-oracle odzd-jupyter
docker inspect --format '{{.State.Health.Status}}' bd-lab-oracle
docker exec odzd-jupyter jupyter server list
```

Jeśli lista serwerów jest pusta, powtórz tylko punkt 4 z kroku 2. Jeśli zawiera adres, otwórz JupyterLab z aktualnym tokenem. Nową serię rozpocznij od sekcji 1 notatnika z nowym jądrem (`Kernel → Restart Kernel`). Każda seria ma własny folder. Po pracy możesz zatrzymać kontener przez `docker stop odzd-jupyter`.

## Braki po laboratoriach

Pliki laboratoryjne i hasło nie wchodzą w skład pakietu. Uzupełnij tylko to, czego brakuje, a następnie wróć do kroku 1.

- **Oracle.** Jeśli nie masz kontenera, sprawdź `docker volume ls`. Gdy został wolumen `bd-lab-oracle-data` z działającą bazą, zachowaj go i odtwórz sam kontener według L1 A5 z obrazem z A2. Przy zupełnie nowej instalacji potrzebujesz obu archiwów `BD-LAB-ORACLE-26AI.tar` i `BD-LAB-ORACLE-26AI-DATA.tar.gz`. Wykonaj L1 A2–A5 i sprawdź konto `BD_LAB` w `FREEPDB1` według B2. Pomiń A0, a A4 stosuj wyłącznie na pustym wolumenie, bo usuwa jego zawartość.
- **Sterownik.** Użyj `ojdbc11.jar` z L4. W przykładach leży w `C:\BD-LAB\drivers`.
- **Obraz Spark.** Zaimportuj go z materiałów L4/L5 poleceniem `docker load -i 'C:\BD-LAB\BD-LAB-SPARK-MONGO-4.2.0.tar'`.

## Gdy coś nie działa

| Objaw | Co zrobić |
| --- | --- |
| Docker nie odpowiada | Poczekaj, aż `docker ps` zwróci listę kontenerów. |
| Nazwa `odzd-jupyter` jest zajęta | Sprawdź `docker inspect --format '{{json .Mounts}}' odzd-jupyter`. Jeśli wskazuje ten pakiet, użyj kroku 5. Jeśli wskazuje inną kopię, wróć do tamtego folderu lub użyj innej nazwy kontenera w każdym poleceniu. |
| JupyterLab się nie otwiera | Sprawdź `docker port odzd-jupyter`, token i wynik `docker exec odzd-jupyter jupyter server list`. |
| Brak modułu `pyspark` | Użyj serwera z kroku 2, punkt 4, z ustawionym `PYTHONPATH`. Sprawdź, czy otwierasz port projektu zamiast portu Jupytera z L5. |
| `ORA-01017` | Zweryfikuj hasło konta `BD_LAB` według L1 B2. |
| Błąd połączenia z `bd-lab-oracle` | Sprawdź stan `healthy` i sieć obu kontenerów przez `docker network inspect bd-lab-spark`. |
| Brak sterownika JDBC | Sprawdź `docker exec odzd-jupyter ls -l /opt/spark/jars/ojdbc11.jar` oraz położenie pliku na dysku. |
| Przerwana seria lub brak pamięci przy 1 mln | Zachowaj wcześniejsze pełne wyniki. Wróć do dwóch skal, zrestartuj jądro i uruchom notatnik od początku. Opisz ograniczenie w PDF. |
