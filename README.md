# Stock Screener SMI

Automatyczny screener akcji z USA i Europy. Szuka spółek, w których tygodniowy wskaźnik SMI zawraca w górę, a potem filtruje je po wycenie i jakości biznesu. Raport powstaje w dni robocze i jest publikowany na GitHub Pages.

**[Otwórz aktualny raport](https://heki-pm.github.io/stock-screener/)** · [Screener główny](https://heki-pm.github.io/stock-screener/screener.html) · [Full Scan](https://heki-pm.github.io/stock-screener/index_all.html) · [Forward-test](https://heki-pm.github.io/stock-screener/forward_test.html)

> To narzędzie do wstępnego wyszukiwania spółek, a nie lista rekomendacji. Obecność spółki na liście oznacza tylko, że przeszła opisane niżej filtry.

## Jak to działa

1. **Lista spółek:** NASDAQ, NYSE i AMEX (z S&P 500) oraz 366 spółek z 11 rynków europejskich. Fundusze zamknięte, ETF-y i ETN-y są pomijane. Razem ok. 6,9 tys. tickerów.
2. **Sygnał:** SMI(10,3,3) na świecach tygodniowych.
3. **Dane finansowe:** dla spółek z sygnałem pobierane są fundamenty, kapitalizacja i wolumen.
4. **Filtry:** z tych samych danych powstają listy opisane w następnej sekcji.
5. **Ocena i sortowanie:** punkty techniczne, zgodność interwałów, sugerowany stop loss i ostrzeżenia.

Skan trwa zwykle 6–13 minut.

## Listy

| Lista | Sygnały | Filtry |
|---|---|---|
| **Screener główny** | Strong BUY, Turning Up | wszystkie filtry poniżej |
| **Full Scan** | Strong BUY, BUY, Turning Up | tylko kapitalizacja i wolumen |
| **Early D1** | jeszcze bez sygnału tygodniowego | SMI tygodniowe tuż pod swoją średnią i świeże przecięcie na interwale dziennym |

### Sygnały

| Sygnał | Warunek na SMI tygodniowym |
|---|---|
| **Strong BUY** | przecięcie średniej od dołu albo wyjście ze strefy wyprzedania, gdy w tym lub poprzednim tygodniu SMI ≤ −40 |
| **BUY** | takie samo przecięcie, ale poza strefą wyprzedania |
| **Turning Up** | SMI zaczyna rosnąć, ale jest jeszcze pod średnią |

Bieżąca świeca tygodniowa jest niezamknięta, więc sygnał z początku tygodnia może do piątku zniknąć.

### Filtry screenera głównego

| Kryterium | Próg |
|---|---|
| Kapitalizacja | co najmniej 200 mln |
| Średni wolumen dzienny | co najmniej 300 tys. akcji |
| Cena | do 150 (w walucie notowania) |
| EPS za 12 miesięcy | powyżej 0 |
| Dyskonto od szczytu z 52 tygodni | co najmniej 30% |
| Quick Ratio | co najmniej 1,0 |
| ROIC | co najmniej 15% |
| Dług / kapitał własny | do 1,0 |
| Marża brutto | co najmniej 30% |

Dwie zasady, które warto znać przy czytaniu listy:

- **Brak danych przepuszcza spółkę.** Odrzuca tylko jawnie zła wartość. Spółka bez żadnych fundamentów ma oznaczenie `FUND ?`.
- **Fuzzy rescue.** Spółka, która nie spełnia dokładnie jednego z pięciu ostatnich progów, i to nieznacznie, może wejść na listę, jeśli jej łączna ocena jakości wynosi co najmniej 65 na 100. Takie pozycje mają `fuzzy_rescue: true`. Ujemny EPS zawsze odrzuca.

### Dodatkowe oceny

- **Tech Score (0–12):** suma punktów za sygnał, strefę SMI, dywergencję, wolumen, jakość spółki, siłę względną i fazę Wyckoffa. Oznaki dystrybucji odejmują punkty.
- **MTF Score (0–5):** zgodność interwału dziennego, tygodniowego i miesięcznego.
- **Stop loss:** wyższy z dwóch poziomów (cena minus 2 × ATR(14) albo tuż pod dołkiem z 4 tygodni), razem z ryzykiem w procentach.
- **Ostrzeżenia:** słaby trend miesięczny i wyniki finansowe w ciągu 14 dni.

## Źródła danych

| Dane | Źródło |
|---|---|
| Ceny i wolumen | Yahoo Finance |
| Fundamenty spółek z USA i ADR | SEC EDGAR (10-K, 10-Q, 20-F, 40-F), a gdy brak danych, Yahoo Finance |
| Fundamenty spółek europejskich | Yahoo Finance |
| Listy spółek z USA | [US-Stock-Symbols](https://github.com/rreichel3/US-Stock-Symbols), [s-and-p-500-companies](https://github.com/datasets/s-and-p-500-companies) |

Pole `fund_source` mówi, skąd pochodzą fundamenty danej spółki. Dla raportów 20-F i 40-F EPS i przychody są w walucie sprawozdania (`fin_currency`) i dotyczą akcji zwykłej, więc nie należy ich porównywać z ceną ADR.

## Pliki wynikowe

Wszystko trafia do katalogu [`results/`](results/) i na GitHub Pages.

| Plik | Zawartość |
|---|---|
| `index.html`, `screener.html`, `index_all.html` | strona startowa, screener główny, Full Scan |
| `results_main.json`, `.csv` | screener główny |
| `results.json`, `.csv` | Full Scan |
| `results_early.json`, `.csv` | Early D1 |
| `results_main_RRRR-MM-DD.json`, `results_early_RRRR-MM-DD.json` | kopie z danego dnia |
| `meta.json` | czas i zakres skanu, liczby pozycji, stan rynku, jakość danych |
| `tv_main.txt`, `tv_all.txt`, `tv_early.txt` | listy do importu w TradingView (`*_clean.txt`: same tickery) |
| `to_analyze.json` | wybrane spółki do dalszej analizy |
| `forward_test.html`, `forward_test.json` | wyniki forward-testu |

Katalogi `docs/`, `results_all/` i `static/` oraz pliki `results/*_all.json` i `results/*_all.csv` pochodzą z maja 2026 r. i nie są już aktualizowane.

Przed użyciem listy sprawdź w `meta.json` pole `data_quality.level`. Wartość `degraded` lub `poor` oznacza, że dużej części listy głównej brakuje danych, zwykle z powodu limitów Yahoo.

## Automatyzacja

| Workflow | Kiedy | Co robi |
|---|---|---|
| [Stock Screener SMI](.github/workflows/screener.yml) | dni robocze ok. 12:00 UTC (wywoływany z zewnątrz) lub ręcznie | skan, zapis wyników w repozytorium, publikacja na Pages, powiadomienie n8n |
| [Stock Screener Watchdog](.github/workflows/screener-watchdog.yml) | dni robocze 12:30 UTC | sprawdza, czy skan się udał, i w razie potrzeby uruchamia go ponownie |
| [Forward-test sygnałów SMI](.github/workflows/forward-test.yml) | soboty 06:47 UTC | liczy, jak spółki z listy głównej zachowały się po 4, 8 i 12 tygodniach, także względem SPY i VGK |

**Ręczne uruchomienie:** Actions → Stock Screener SMI → Run workflow. Skan nie ma parametrów, a progi ustawia się w sekcji `KONFIGURACJA` pliku [`scripts/screener.py`](scripts/screener.py). Przebieg z innej gałęzi niż `main` zapisuje wyniki tylko na tej gałęzi: nie publikuje strony i nie powiadamia n8n.

**Sekrety repozytorium:**

| Sekret | Do czego |
|---|---|
| `SEC_USER_AGENT` | nazwa i e-mail wymagane przez SEC; bez nich fundamenty pochodzą z Yahoo |
| `N8N_WEBHOOK_SECRET` | powiadomienie n8n po skanie z `main` |

## Uruchomienie lokalne

Workflow używa Pythona 3.11.

```bash
pip install -r requirements.txt
export SEC_USER_AGENT="Imię Nazwisko adres@example.com"
python scripts/screener.py
```

Raport powstanie w `results/index.html`. Pobrane dane są przechowywane w `.cache/`, więc kolejny skan jest szybszy.

## Zastrzeżenie

Projekt służy wyłącznie do celów informacyjnych i edukacyjnych. Nie jest poradą ani rekomendacją inwestycyjną. Dane pochodzą z zewnętrznych źródeł i mogą zawierać błędy. Inwestowanie wiąże się z ryzykiem utraty kapitału.
