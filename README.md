# FlatWatch — Real Estate Monitor

Projekt do monitorowania ofert mieszkań z wykorzystaniem Pythona, SQLite i Streamlit.

Aplikacja pozwala:
- zapisywać dane o mieszkaniach do bazy SQLite,
- śledzić zmiany w ofertach,
- przeglądać aktualne, archiwalne i sprzedane mieszkania,
- filtrować wyniki po deweloperze, inwestycji, cenie za m², metrażu i zakresie dat.

## Technologie

- Python
- SQLite
- Pandas
- NumPy
- Streamlit

Jak działa projekt

Projekt korzysta z lokalnej bazy danych flats.db, w której przechowywane są kolejne odczyty ofert mieszkań.

Dashboard:

porównuje najnowszy zapis z poprzednim,

wykrywa zmiany w polach takich jak cena, metraż, status czy cena za m²,

klasyfikuje oferty jako:

Aktywne

Archiwum

Sprzedane

Inne

Najważniejsze funkcje

parsowanie i normalizacja danych liczbowych,

filtrowanie ofert po wielu kryteriach,

wykrywanie zmian między kolejnymi zapisami,

oznaczanie mieszkań jako sprzedane lub zarchiwizowane,

interaktywny podgląd danych w Streamlit.

