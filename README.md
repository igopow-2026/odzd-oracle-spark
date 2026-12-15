# Analiza sprzedaży w Oracle SQL i Apache Spark

Projekt z przedmiotu **Obsługa dużych zbiorów danych**. Porównujemy czas przygotowania trzech raportów na tych samych danych w Oracle i w PySpark po odczycie przez JDBC. Sprawdzamy sprzedaż miesięczną, TOP 10 produktów i TOP 10 klientów.

## Jak uruchomić projekt po laboratoriach

1. Pobierz repozytorium przez **Code → Download ZIP** i rozpakuj je lub sklonuj repozytorium.
2. Otwórz PowerShell w folderze **`pakiet`**, obok pliku `PROJEKT_ODZD.ipynb`.
3. Przejdź do **[instrukcji uruchomienia](pakiet/README.md)**. Przydadzą się Oracle z L1, sterownik JDBC z L4 oraz obraz Spark z L5.

W [notatniku](pakiet/PROJEKT_ODZD.ipynb) najpierw sprawdź trzy raporty na próbce. Domyślna seria obejmuje 10 tys. i 100 tys. pozycji zamówień. Pomiar dla 1 mln pozycji jest opcjonalny.

Wyniki znajdziesz w `pakiet/wyniki/`. Przekaż zespołowi wykonany notatnik, pełny folder jednej serii i opis środowiska. Git pomija lokalny folder wyników.

## Materiały zespołu

- [Podział pracy](PODZIAL_PRACY.md)
- [Opis projektu, metodyka i lista elementów sprawozdania](pakiet/OPIS_PROJEKTU.md)
- [Schemat Oracle](pakiet/sql/schemat.sql), [generator danych](pakiet/dane.py) i [raporty obu wariantów](pakiet/raporty.py)
