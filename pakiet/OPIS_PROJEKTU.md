# Porównanie analizy danych sprzedażowych w Oracle SQL i Apache Spark

## 1. Co robimy i po co

Sklep przechowuje zamówienia w Oracle i potrzebuje trzech raportów sprzedażowych. Sprawdzamy dwa sposoby ich przygotowania. W pierwszym wariancie obliczenia wykonuje baza Oracle. W drugim Spark odczytuje dane przez sterownik JDBC i wykonuje obliczenia w PySpark. Sprawdzamy, czy oba warianty dają identyczne wyniki i jak zmienia się czas uzyskania raportu wraz ze wzrostem liczby pozycji zamówień.

Obliczenia w bazie pozwalają przesłać do klienta tylko gotowy raport. Spark pozwala opisać te same przekształcenia w Pythonie, ale musi najpierw pobrać dane. Porównujemy czas, przepustowość oraz nakład pracy potrzebny do implementacji i konfiguracji obu rozwiązań.

## 2. Jak przygotowujemy dane

Dane są syntetyczne. Generator w Pythonie, uruchomiony z tym samym ziarnem losowania (`2026`) i tą samą skalą, odtwarza ten sam zbiór. Każde zamówienie ma datę z 2025 r. i do czterech pozycji. Notatnik wczytuje dane do Oracle przed pomiarem danej skali. Rozmiar zbioru oznacza liczbę **pozycji zamówień**, czyli wierszy w `ODZD_ORDER_ITEMS`.

| Tabela Oracle | Zawartość |
| --- | --- |
| `ODZD_CUSTOMERS` | Identyfikatory i nazwy klientów |
| `ODZD_PRODUCTS` | Identyfikatory i nazwy produktów |
| `ODZD_ORDERS` | Zamówienia z klientem, datą i statusem |
| `ODZD_ORDER_ITEMS` | Pozycje przypisane do zamówień i produktów, z ilością i ceną jednostkową w groszach |

Używamy własnych danych syntetycznych, aby zmieniać skalę bez dostępu do danych klientów sklepu. Dla każdej z poniższych skal zamówienie ma cztery pozycje.

| Pozycje | Zamówienia | Klienci | Produkty |
| ---: | ---: | ---: | ---: |
| 10 000 | 2 500 | 500 | 250 |
| 100 000 | 25 000 | 5 000 | 1 000 |
| 1 000 000 (opcjonalnie) | 250 000 | 50 000 | 1 000 |

Generator losuje klienta, dzień roku i status zamówienia z ziarnem `2026`. Prawdopodobieństwa wynoszą 85% dla `ZREALIZOWANE`, 10% dla `NOWE` i 5% dla `ANULOWANE`. Dla pozycji osobny generator z ziarnem `2027` losuje produkt, ilość od 1 do 5 i składnik ceny od 0 do 99 groszy. Cena jednostkowa w groszach to `500 + 37 × product_id + składnik losowy`. Taki model wiąże cenę z identyfikatorem produktu i upraszcza rzeczywiste zachowania zakupowe.

Notatnik tworzy tabele według [schematu SQL](sql/schemat.sql) i ładuje dane partiami po 5000 wierszy. Klucze obce pilnują powiązań, a ograniczenia tabel wymuszają dozwolone statusy oraz dodatnie ilości i ceny. W razie błędu ładowania moduł `dane.py` wycofuje transakcję.

W Oracle indeksujemy trzy klucze obce — `order_id` i `product_id` w pozycjach oraz `customer_id` w zamówieniach. Dzięki temu przy wymianie zbioru Oracle może sprawdzić powiązania bez wielokrotnego przeglądania całej tabeli. Oba warianty korzystają z tych samych tabel z indeksami. Przy opisie konfiguracji uwzględnij indeksy, ponieważ mogą wpływać na plany zapytań Oracle.

## 3. Jak działają oba warianty

```mermaid
flowchart LR
    generator["Generator danych w Pythonie"] --> data["Cztery tabele sprzedaży w Oracle"]
    data --> sql["Oracle SQL wykonuje raport"]
    data -->|Odczyt tabel przez JDBC| spark["PySpark wykonuje raport"]
    sql --> notebook["Jupyter porównuje wyniki i zapisuje pomiary"]
    spark --> notebook
```

- **Oracle SQL.** Notatnik wysyła zapytanie do Oracle. Baza łączy tabele, filtruje zamówienia i sumuje sprzedaż. Do notatnika wracają wiersze gotowego raportu.
- **PySpark przez JDBC.** Spark odczytuje osobno tabele potrzebne do danego raportu. Filtrowanie, łączenie, liczenie wartości pozycji i grupowanie wykonuje w PySpark. Gotowy wynik trafia do notatnika po wywołaniu `collect()`.

Oba warianty korzystają z tych samych tabel Oracle. Każdy raport wymaga zamówień i pozycji. Ranking produktów dodatkowo odczytuje produkty, a ranking klientów odczytuje klientów. W ustawieniach JDBC wyłączamy przekazywanie filtrów i agregacji do Oracle. Spark pobiera dane partiami po 5000 wierszy.

### Środowisko laboratoryjne

| Element | Konfiguracja i rola |
| --- | --- |
| Oracle z L1 | Oracle 26ai Free `23.26.3.0.0`, usługa `FREEPDB1`, schemat `BD_LAB`. Zapewnia wspólne źródło danych i wykonuje wariant SQL. |
| Integracja z L4 | Sieć Docker `bd-lab-spark` i sterownik Oracle JDBC `23.26.4.0.0` łączą kontener Spark z Oracle. |
| Eksperyment z L5 | Obraz `bd-lab-spark-mongo:4.2.0`, Python `3.10.12` i JupyterLab. Jeden notatnik steruje pomiarami, sprawdza wyniki i tworzy wykresy. Wersje bibliotek zapisano w [requirements.txt](requirements.txt). |
| Spark Local z L6 | Spark `4.2.0` używa dwóch wątków (`local[2]`), czterech partycji ustawionych dla operacji shuffle i strefy UTC. Oba warianty działają na jednym komputerze. |

## 4. Jakie raporty liczymy

Do sprzedaży wliczamy pozycje zamówień o statusie `ZREALIZOWANE`. Wartość pozycji to ilość pomnożona przez cenę jednostkową zapisaną w tej pozycji. Przykładowo 2 sztuki po 1500 groszy dają 3000 groszy sprzedaży. Oba warianty liczą i zwracają kwoty w całych groszach.

1. **Sprzedaż miesięczna** — suma wartości pozycji według miesiąca z daty zamówienia.
2. **TOP 10 produktów** — maksymalnie 10 produktów o najwyższej łącznej wartości sprzedaży.
3. **TOP 10 klientów** — maksymalnie 10 klientów o najwyższej łącznej wartości sprzedaży.

Przy remisie w rankingu wyższą pozycję zajmuje produkt lub klient o niższym identyfikatorze. Próbka kontrolna sprawdza tę regułę, miesięczne sumy i filtrowanie zamówień. Oczekujemy po 3000 groszy w styczniu i lutym, a także remisów w obu rankingach. Notatnik sprawdza wynik każdego wariantu względem tych ręcznie wyliczonych wartości.

## 5. Jak testujemy i mierzymy czas

1. Uruchamiamy próbkę kontrolną. Po jej zaliczeniu przechodzimy do 10 tys. i 100 tys. pozycji. Skala 1 mln jest dostępna po dopisaniu jej do `SCALES` w notatniku.
2. Dla każdej skali ładujemy dane raz. Dla każdej kombinacji raportu i wariantu wykonujemy jedną rozgrzewkę i pięć pomiarów. Oba warianty mierzymy na tym samym komputerze i naprzemiennie zmieniamy ich kolejność. Podczas serii sprawdzamy, czy kolejne wyniki obu wariantów zgadzają się z wynikiem z rozgrzewki Oracle dla danego raportu i skali.
3. Mierzymy czas od rozpoczęcia raportu do odebrania wszystkich wierszy wyniku. W Oracle obejmuje to wykonanie zapytania i pobranie wyniku. W Spark każda próba obejmuje ponowny odczyt i transfer danych przez JDBC. Generowanie i ładowanie danych, inicjalizację sesji oraz zapis pomiarów rozpatrujemy osobno.
4. Porównujemy mediany z pięciu pomiarów po rozgrzewce. Przepustowość raportu obliczamy, dzieląc liczbę pozycji w zbiorze wejściowym przez medianę czasu w sekundach.

Próby techniczne pakietu potwierdziły zgodność raportów na próbce oraz dla 10 tys., 100 tys. i 1 mln pozycji. Do sprawozdania wybierz jedną pełną serię z komputera, na którym wykonujesz pomiary. Podaj faktycznie użyte wersje i skale.

## 6. Gdzie szukać wyników i co z nich odczytać

Każda seria tworzy osobny podkatalog w `wyniki/`.

| Plik | Jak z niego korzystać |
| --- | --- |
| `pomiary.csv` | Porównaj pojedyncze próby i sprawdź, jak rozgrzewka różni się od kolejnych pomiarów. |
| `podsumowanie.csv` | Odczytaj medianę czasu i przepustowość dla każdej skali, raportu i wariantu. |
| `dane_<liczba_pozycji>.zip` | Każde archiwum zawiera cztery tabele wejściowe w CSV. Notatnik eksportuje je z Oracle po pomiarach dla danej skali, przed załadowaniem kolejnego zbioru. |
| Trzy wykresy PNG | Porównaj warianty dla każdego raportu i zobacz, jak czas zmienia się wraz z wielkością danych. |
| `srodowisko.json` | Sprawdź wersje narzędzi, konfigurację Sparka oraz osobne czasy połączenia z Oracle i inicjalizacji sesji Spark. |

### Jak opracować wyniki

1. Dla tego samego raportu i skali porównaj `mediana_s` oraz `pozycje_na_s`. Iloraz mediany Spark i mediany Oracle równy np. 2 oznacza, że w tej serii Spark potrzebował dwa razy więcej czasu. Do obliczeń używaj CSV, bo etykiety wykresów są zaokrąglone.
2. Porównaj próbę 0 z medianą prób 1–5. Rozgrzewkę poprzedza próbka kontrolna, więc nie jest to pierwszy start środowiska. Osobno opisz czasy połączenia i utworzenia sesji z `srodowisko.json`. Oracle i system operacyjny mogą korzystać z buforów.
3. Uwzględnij, że pomiar Spark obejmuje transfer przez JDBC. Nie mierzymy tego transferu osobno, więc nie przypisuj mu całej różnicy. Wyjaśnij też wpływ konfiguracji i porównaj złożoność implementacji obu wariantów.
4. Uzasadnij wybór rozwiązania dla sklepu konkretnymi wynikami. Wskaż ograniczenia związane z danymi syntetycznymi i trybem lokalnym. Eksperyment nie mierzy wydajności klastra wielomaszynowego.

## 7. Jak korzystać z pakietu

- Instrukcja prowadzi od uruchomienia kontenerów do sprawdzenia plików wynikowych. [README.md](README.md)
- Notatnik uruchamia próbkę kontrolną, pomiary i opracowanie danych. [PROJEKT_ODZD.ipynb](PROJEKT_ODZD.ipynb)
- Schemat SQL definiuje tabele, klucze i dopuszczalne wartości. [schemat.sql](sql/schemat.sql)
- Moduł danych zawiera generator, próbkę kontrolną i ładowanie danych do Oracle. [dane.py](dane.py)
- Moduł raportów zawiera zapytania Oracle, obliczenia PySpark oraz pomiar czasu. [raporty.py](raporty.py)
- Plik zależności określa wersje bibliotek Pythona instalowanych w kontenerze Jupyter. [requirements.txt](requirements.txt)

Pierwsza osoba przygotowuje pakiet i udostępnia go na GitHubie. Druga osoba uruchamia projekt według instrukcji, wykonuje pomiary i opracowuje wyniki. Wspólnie przygotowujecie wnioski do dokumentacji PDF i prezentację.

## 8. Co uzupełnić przed oddaniem projektu

Ten opis stanowi materiał do sprawozdania. Po wykonaniu pomiarów przygotujcie wspólny PDF zgodnie z punktami 8–9 wytycznych ODZD.

- [ ] Strona tytułowa z przedmiotem, tytułem projektu, imionami i nazwiskami oraz odpowiedzialnością każdej osoby. Opiszcie faktyczny podział wykonanej pracy.
- [ ] Problem, cel, uzasadnienie tematu, wymagania funkcjonalne i techniczne, dane oraz uzasadnienie wyboru technologii.
- [ ] Diagram przepływu danych, porównanie architektur, opis implementacji i odwołania do plików. Przy eksporcie sprawdźcie, czy diagram z części 3 jest widoczny jako rysunek.
- [ ] Warunki i metodyka testów, wersje, parametry komputera i Dockera, ograniczenia sprzętu, wyniki kontroli zgodności, tabele i wykresy z jednej serii.
- [ ] Interpretacja pomiarów, zalety i ograniczenia obu wariantów oraz uzasadniona rekomendacja dla sklepu.
- [ ] Instrukcja uruchomienia, spis wykorzystanych źródeł i materiałów laboratoryjnych oraz spis załączników z nazwami plików.

Do zadania **Projekt** w MS Teams dołączcie PDF, pakiet z kodem i instrukcją, wykonany notatnik i kompletny katalog wybranej serii wraz z archiwami danych. Termin oddania to **7 stycznia 2027 r.** Przygotujcie też demonstrację obu wariantów lub prezentację wyników.
