# Podział pracy w projekcie ODZD

**Temat** — Porównanie analizy danych sprzedażowych w Oracle SQL i Apache Spark

Instrukcja uruchomienia jest w [README](pakiet/README.md). [Opis projektu](pakiet/OPIS_PROJEKTU.md) zawiera też wskazówki do interpretacji wyników i listę elementów końcowego PDF.

## Osoba 1 — przygotowanie pakietu i udostępnienie na GitHubie

- Przygotowuje schemat Oracle, generator danych ze stałym ziarnem losowania, skrypt ładowania oraz próbkę do sprawdzenia raportów.
- Implementuje trzy raporty w Oracle SQL i PySpark z odczytem tabel przez JDBC. Przygotowuje notatnik do porównania wyników, pomiaru czasu oraz zapisu danych, tabel i wykresów.
- Sprawdza działanie pakietu i udostępnia go z instrukcją uruchomienia w środowisku laboratoryjnym.

## Osoba 2 — uruchomienie projektu i opracowanie wyników

- Pobiera pakiet z GitHuba lub rozpakowuje ZIP. Uruchamia projekt w środowisku po laboratoriach i sprawdza zgodność trzech raportów na próbce.
- Uruchamia pomiary dla 10 tys., 100 tys. i, jeśli pozwoli na to sprzęt, 1 mln pozycji. Notatnik automatycznie wykonuje jedną rozgrzewkę i pięć pomiarów dla każdej skali, raportu i wariantu. Sprawdza też zgodność wyników.
- Weryfikuje zapisane pliki, porównuje mediany i przepustowość oraz opisuje wyniki i ograniczenia w dokumentacji. Przekazuje zespołowi wykonany notatnik, pełny folder wybranej serii z `wyniki/` i parametry komputera oraz Dockera.

## Schemat Oracle i reguły raportów

| Tabela | Kolumny | Powiązania |
| --- | --- | --- |
| `ODZD_CUSTOMERS` | `customer_id` (klucz główny), `customer_name` | |
| `ODZD_PRODUCTS` | `product_id` (klucz główny), `product_name` | |
| `ODZD_ORDERS` | `order_id` (klucz główny), `customer_id`, `order_date`, `status` | `customer_id` wskazuje klienta |
| `ODZD_ORDER_ITEMS` | `order_item_id` (klucz główny), `order_id`, `product_id`, `quantity`, `unit_price_grosze` | `order_id` wskazuje zamówienie, a `product_id` produkt |

- **Statusy zamówień.** Dopuszczamy `NOWE`, `ZREALIZOWANE` i `ANULOWANE`. Do wszystkich raportów wliczamy tylko `ZREALIZOWANE`.
- **Wartość sprzedaży.** Dla każdej pozycji liczymy `quantity × unit_price_grosze`. Cena jednostkowa pochodzi z pozycji zamówienia. Kwoty w obliczeniach i wynikach zapisujemy jako całkowitą liczbę groszy.
- **Sprzedaż miesięczna.** Sumujemy wartości pozycji według miesiąca z `order_date`. Wynik zwracamy jako `YYYY-MM` i sumę w groszach, od najstarszego miesiąca.
- **TOP 10 produktów i klientów.** Sumujemy wartości pozycji według `product_id` lub `customer_id`. Sortujemy po sumie malejąco, a przy remisie po identyfikatorze rosnąco. Po posortowaniu bierzemy maksymalnie 10 wierszy.

## Zadania wspólne

- Omawiamy wyniki i wspólnie formułujemy wnioski do dokumentacji PDF. W dokumencie zapisujemy wkład każdej osoby.
- Razem przygotowujemy prezentację i dzielimy się omówieniem projektu. Osoba 1 przedstawia dane i oba warianty, a osoba 2 pokazuje przebieg testów i wyniki.

**Termin oddania** — 7 stycznia 2027 r.
