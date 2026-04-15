# Osnova přednášky: Úvod do Spark / PySpark (PyVo Praha)

> Cíl: vysvětlit Spark Python publiku tak, aby si odneslo:
> 1. **proč Spark existuje**
> 2. **co Spark vlastně je**
> 3. **kdy ho použít a kdy ne**
> 4. základní mentální modely: **driver, executors, partitions, shuffle, lazy evaluation**
>
> Styl: raději mít víc materiálu a opěrných bodů, než příliš stručnou osnovu. Některé slidy lze při prezentaci přeskočit.

---

## Hlavní příběh přednášky

Jedna možná věta, která drží celou přednášku pohromadě:

**„Spark není zajímavý proto, že je to slavná big data technologie. Spark je zajímavý proto, že řeší situaci, kdy už jeden stroj nestačí — kapacitou, časem nebo architekturou.“**

Druhá nosná věta:

**„Pokud se problém rozumně vejde na jeden stroj, Spark často není první volba. Pokud už jeden stroj nestačí, Spark je jeden z nejdůležitějších standardních nástrojů.“**

---

## Co chci, aby si publikum odneslo

### Hlavní takeaway
* **Spark je distribuovaný výpočetní engine**, ne databáze a ne jen Python knihovna.
* **PySpark je Python API nad Spark enginem**, který historicky běží hlavně v JVM.
* **Spark dává smysl hlavně tehdy, když jeden stroj nestačí** nebo když už data žijí v distribuovaném storage.
* **Nejdražší věci ve Sparku bývají přesuny dat** — typicky `shuffle`.
* **Nejlepší výkon bývá při použití DataFrame / SQL API**, ne při psaní vlastních Python UDF.
* **Parquet / Delta / layout dat jsou skoro stejně důležité jako samotný engine.**

### Vedlejší takeaway
* Polars, DuckDB a PostgreSQL nejsou konkurence, kterou je třeba porazit. Jsou to často **lepší nástroje pro menší nebo lokální problémy**.
* Spark není „větší pandas“. Je to jiný mentální model.
* Distribuované počítání není těžké jen kvůli výkonu, ale i kvůli **správnosti, fault tolerance a koordinaci**.

---

# 1) Budování kontextu: svět jednoho stroje

## 1a) PostgreSQL – náš bezpečný přístav

### Hlavní message
PostgreSQL je pro spoustu Python vývojářů výchozí mentální model práce s daty: spolehlivý, univerzální, výkonný. A často úplně stačí.

### Co říct
* PostgreSQL umí neuvěřitelně moc:
  * relační data
  * indexy
  * transakce
  * JSON
  * fulltext
  * GIS
* Pro velkou část aplikací i analytiky je to „default answer“.
* Je to ale primárně **jeden databázový server / jeden stroj / jedna instance**.
* Když potřebujeme víc výkonu, často škálujeme **vertikálně**:
  * víc RAM
  * víc CPU
  * rychlejší disk
* To funguje dlouho, ale:
  * je to drahé
  * má to strop
  * některé workloady už prostě jeden stroj neutáhne

### Mentální model
* PostgreSQL je skvělé na:
  * „najdi mi konkrétní objednávku“
  * „vrať mi posledních 20 transakcí uživatele“
  * „udělej report nad rozumně velkou tabulkou“
* Spark řeší jinou kategorii problému:
  * „proskenuj obrovské množství dat“
  * „spusť výpočet paralelně nad clusterem“
  * „pracuj nad daty v object storage / data lake“

### Poznámka pro tebe
Nerozjíždět dlouhou odbočku do PostgreSQL feature listu. Je to jen most k tématu „jeden stroj vs. více strojů“.

### Možný slide
* Nadpis: **Jeden stroj je překvapivě silný**
* Body:
  * PostgreSQL zvládne víc, než si lidé myslí
  * vertikální škálování funguje dlouho
  * ale má strop

---

## 1b) Polars – moderní lokální analytika

### Hlavní message
Pokud data tečou do jednoho stroje, Polars je dnes pro Python publikum velmi silný default.

### Co říct
* Polars je pro mnoho analytických úloh na jednom stroji skvělá volba:
  * rychlé
  * moderní API
  * sloupcové zpracování
  * lazy execution
* Pro Python publikum je to důležitý referenční bod:
  * „nemusím hned sahat po Sparku“
* Spark není náhrada za Polars v každé situaci.
* Spark začíná dávat smysl, když:
  * data se nevejdou do RAM jednoho stroje
  * výpočet trvá příliš dlouho i na silném stroji
  * data už jsou distribuovaná
  * potřebujeme robustní produkční pipeline nad velkým objemem dat

### Dobrá formulace
**„Polars je local hero. Spark je scale-out engine.“**

### Pozor
Neříkat to jako „Polars je moderní a Spark je starý“. Spíš:
* Polars řeší výborně **single-node**
* Spark řeší **distributed execution**

### Možný slide
Tabulka:

| Situace | Pravděpodobná volba |
|---|---|
| Data se vejdou na notebook / server | Polars / DuckDB / pandas |
| Data jsou v data lake a jsou velká | Spark |
| Potřebuji cluster a fault tolerance | Spark |

---

## 1c) Cloud a disposable resources

### Hlavní message
Dnes už hardware není něco, co musíme vlastnit jako jeden obří server. Můžeme si pronajmout mnoho menších strojů a výpočet rozdělit.

### Co říct
* V cloudu je běžné:
  * spustit cluster jen na dobu výpočtu
  * po dokončení ho zahodit
* To mění ekonomiku:
  * místo jednoho monstrózního serveru můžeme mít více menších workerů
* Distribuce se stává praktickou, ne jen akademickou myšlenkou.

### Mentální model
* Dřív: „máme jeden velký server“
* Dnes: „máme pool výpočetních zdrojů, které můžeme krátkodobě přidělit“

### Možný přechod
**„Jakmile připustíme, že výpočet může běžet na více strojích, musíme změnit způsob, jak o datech a algoritmech přemýšlíme.“**

---

# 2) Co je Spark vlastně zač

## 2a) Jednovětá definice

### Definice
**Spark je distribuovaný výpočetní engine pro zpracování velkých dat nad clusterem strojů.**

### Co explicitně říct
Spark:
* **není databáze**
* **není storage**
* **není jen Python knihovna**
* **není jen SQL engine**, i když SQL umí velmi dobře

Spark je engine, který:
* načte data
* sestaví plán výpočtu
* rozdělí práci
* pošle ji na workery
* sesbírá výsledky

### Možný slide
* Spark = engine
* Data bývají v:
  * S3 / object storage
  * HDFS
  * ADLS / GCS
  * Parquet / Delta souborech
* Spark nad nimi provádí výpočty

---

## 2b) Driver a executors

### Hlavní message
Nejdůležitější mentální model pro začátečníka: **driver je mozek, executors jsou dělníci**.

### Co říct
* **Driver**
  * řídí job
  * drží logiku aplikace
  * plánuje execution
  * koordinuje tasky
* **Executors**
  * běží na workerech
  * zpracovávají partitiony dat
  * provádějí tasky
  * drží část dat v paměti / na lokálním disku

### Jednoduchá analogie
* Driver = stavbyvedoucí
* Executors = dělníci na stavbě
* Partitions = hromádky materiálu
* Shuffle = přehazování materiálu mezi dělníky podle nového plánu

### Poznámka
Tohle je velmi důležité, protože bez toho se špatně vysvětluje:
* lazy evaluation
* shuffle
* proč Python UDF bolí
* proč se něco posílá přes síť

### Možný slide
Diagram:
* notebook / Python kód
* driver
* několik executors
* data rozdělená do partitions

---

## 2c) Partitions

### Hlavní message
Spark nepracuje s datasetem jako s jedním kusem. Pracuje s ním jako s množinou **partitionů**.

### Co říct
* Dataset je rozdělen na menší části.
* Každý executor může zpracovávat některé partitiony paralelně.
* Díky tomu Spark škáluje horizontálně.
* Výkon často závisí na tom:
  * kolik je partitionů
  * jak jsou velké
  * jestli jsou rovnoměrně rozložené

### Jednoduchá formulace
**„Spark je rychlý tehdy, když může dělat hodně práce lokálně nad partitiony a nemusí data přesouvat mezi stroji.“**

---

# 3) Data: proč v analytice často čteme skoro všechno

## 3a) OLTP vs OLAP

### Hlavní message
Rozdíl mezi transakčním a analytickým světem je klíčový pro pochopení Sparku.

### Co říct
* **OLTP**
  * hodně malých dotazů
  * hledám konkrétní řádek
  * typicky přes index
  * nízká latence
* **OLAP**
  * čtu velké části dat
  * agreguji
  * joinuji
  * hledám trendy, souhrny, feature engineering
  * throughput je důležitější než latence jednoho dotazu

### Lidské vysvětlení
* OLTP = hledám jehlu v kupce sena
* OLAP = potřebuji zvážit, roztřídit a analyzovat celou kupku sena

### Důležitá pointa
V analytice často nejde problém vyřešit jedním index lookupem. Musíme:
* projít velkou část dat
* seskupit je
* spojit je
* spočítat agregace

### Možný slide
Dvě kolony:
* OLTP: UUID lookup, detail objednávky, login
* OLAP: revenue by month, retention, feature engineering, join eventů s uživateli

---

## 3b) Fenomén sekvenčního čtení

### Hlavní message
Při velkých datech je sekvenční čtení přirozený a často nejefektivnější způsob práce.

### Co říct
* Náhodný přístup je drahý.
* U velkých datasetů je často lepší:
  * číst data po velkých blocích
  * zpracovávat je proudově
  * filtrovat a agregovat během průchodu
* Proto jsou důležité:
  * sloupcové formáty
  * partitioning
  * predicate pushdown
  * column pruning

### Jednoduchá formulace
**„U velkých dat často nevyhrává ten, kdo umí najít jeden řádek. Vyhrává ten, kdo umí efektivně proskenovat obrovský objem dat.“**

---

# 4) Proč je distribuované počítání těžké

## 4a) Historické okénko: MapReduce a Hadoop

### Hlavní message
Spark nevznikl ve vakuu. Navazuje na svět MapReduce, ale snaží se být praktičtější a rychlejší.

### Co říct
* Hadoop / MapReduce byl obrovský krok:
  * ukázal, že lze rozdělit výpočet na mnoho strojů
  * řešil fault tolerance
  * řešil data locality
* Nevýhoda klasického MapReduce:
  * hodně mezivýsledků se materializovalo na disk
  * složitější pipeline byly těžkopádné
* Spark přišel s pohodlnějším execution modelem:
  * DAG výpočtu
  * více práce v paměti
  * lepší ergonomie pro složitější transformace

### Pozor na přesnost
Neříkat „Spark všechno drží v RAM“. To není pravda.
Lepší formulace:
* Spark **často umí využít paměť efektivněji**
* ale stále může:
  * shuffleovat
  * spillovat na disk
  * materializovat mezivýsledky

---

## 4b) Příklad s průměrem: average of averages je špatně

### Hlavní message
Distribuované počítání není jen o výkonu. Je i o správné matematice.

### Příklad
Máme 2 workery a chceme průměrnou cenu objednávky.

* **Worker 1** má objednávky: `[10, 20, 30]`
  * lokální průměr = `20`
* **Worker 2** má objednávky: `[150, 150]`
  * lokální průměr = `150`

Naivní přístup:
* `(20 + 150) / 2 = 85`
* špatně

Správně:
* worker 1 vrátí `(sum=60, count=3)`
* worker 2 vrátí `(sum=300, count=2)`
* reduce:
  * `sum = 360`
  * `count = 5`
  * `avg = 360 / 5 = 72`

### Ponaučení
* Ne každá operace se dá „jen tak“ rozdělit.
* Spark za nás řeší:
  * jak výpočet rozdělit
  * jak mezivýsledky zkombinovat
  * jak to udělat robustně

### Doplňující pointa
Tohle je dobrý moment pro vysvětlení, že ideální distribuované agregace mají:
* asociativní kombinaci
* kompaktní mezivýsledky

### Možný slide
Jeden slide jen s tímto příkladem. Je to velmi silný teaching moment.

---

## 4c) Shuffle – kde se věci prodražují

### Hlavní message
Nejdůležitější praktická věc o Sparku: **shuffle bývá drahý**.

### Co je shuffle
Shuffle je situace, kdy Spark musí data přerozdělit mezi executory podle nového klíče nebo nové organizace dat.

### Typické operace, které shuffle vyvolávají
* `groupBy`
* `join`
* `distinct`
* `orderBy`
* některé `window` operace
* `repartition`

### Proč je shuffle drahý
* data jdou přes síť
* často se zapisují mezivýsledky
* vzniká koordinace mezi mnoha stroji
* může se projevit skew — jeden klíč má příliš mnoho dat

### Jednoduchá formulace
**„Levné je dělat práci tam, kde data už jsou. Drahé je data přeskupovat mezi stroji.“**

### Možný slide
* Local transformace: levnější
* Shuffle transformace: dražší

---

# 5) Jak Spark přemýšlí: lazy evaluation, DAG, optimizer

## 5a) Lazy evaluation

### Hlavní message
Spark většinou neprovádí operace hned. Nejprve si skládá plán.

### Co říct
Když píšu:

```python
df = spark.read.parquet("events")
df = df.filter("country = 'CZ'")
df = df.groupBy("user_id").count()
```

Spark ještě nemusí nic skutečně spočítat.

Teprve když zavolám něco jako:
* `show()`
* `collect()`
* `count()`
* `write.parquet(...)`

tak se plán spustí.

### Proč je to důležité
Díky tomu může Spark:
* spojit více kroků dohromady
* optimalizovat pořadí operací
* vyhnout se zbytečné práci

### Jednoduchá formulace
**„PySpark kód často neříká: udělej to hned. Spíš říká: takhle vypadá recept.“**

---

## 5b) DAG

### Hlavní message
Spark si z transformací skládá graf závislostí — DAG.

### Co říct
* Každá transformace navazuje na předchozí.
* Spark z toho vytvoří plán:
  * co lze dělat paralelně
  * kde jsou hranice mezi stages
  * kde je potřeba shuffle

### Poznámka
Nemusíš jít hluboko do interních detailů. Pro začátečníky stačí:
* Spark si kreslí plán
* plán rozdělí na stages
* stages rozdělí na tasky
* tasky běží na executorech

### Možný slide
Jednoduchý diagram:
read -> filter -> select -> groupBy -> write

---

## 5c) Catalyst Optimizer

### Hlavní message
Když používáš DataFrame / SQL API, Spark neoptimalizuje „tvůj Python“, ale **plán nad datovými operacemi**.

### Co říct
* Catalyst analyzuje logický plán.
* Přepisuje ho do efektivnější podoby.
* Volí fyzický plán provedení.
* Umí věci jako:
  * pushdown filtrů
  * pruning sloupců
  * přeuspořádání některých operací
  * volbu strategie joinu

### Důležitá korekce mentálního modelu
Ne:
* „Spark zrychlí můj Python kód.“

Ano:
* „Spark optimalizuje datové operace, které jsem vyjádřil přes DataFrame / SQL API.“

### Praktický důsledek
Čím víc zůstaneš v nativních Spark operacích, tím víc může optimizer pomoct.

---

## 5d) Akce vs transformace

### Hlavní message
Začátečníkům pomůže rozlišovat:
* **transformace** = skládají plán
* **akce** = spouštějí výpočet

### Příklady
Transformace:
* `select`
* `filter`
* `withColumn`
* `groupBy`
* `join`

Akce:
* `show`
* `count`
* `collect`
* `write`
* `take`

### Praktická rada
Když v notebooku často voláš akce, můžeš:
* zbytečně spouštět job znovu a znovu
* mít pocit, že Spark je pomalý, i když problém je v interaktivním workflow

---

# 6) Spark API: co používat dnes

## 6a) RDD vs DataFrame vs SQL

### Hlavní message
Pro nováčky je dnes default:
* **DataFrame API**
* případně **SQL**

### Co říct
* **RDD**
  * historicky důležité
  * nízkoúrovňové
  * dnes spíš výjimečně
* **DataFrame**
  * hlavní moderní API
  * optimizer mu rozumí
  * nejlepší výchozí volba
* **SQL**
  * first-class citizen
  * často velmi čitelné
  * skvělé pro analytické transformace

### Praktická rada
**„Když nevíš, začni DataFrame API. Když je dotaz přirozeně SQL, klidně použij SQL. RDD nech jako pokročilé téma.“**

---

## 6b) UDF a proč s nimi opatrně

### Hlavní message
Python UDF jsou lákavé, ale často znamenají únik z optimalizovaného světa Spark engine.

### Co říct
* Když použiješ built-in Spark funkce:
  * optimizer jim rozumí
  * Spark je umí plánovat efektivně
* Když použiješ Python UDF:
  * část logiky běží mimo nativní Spark expression engine
  * bývá to pomalejší
  * hůř se to optimalizuje

### Důležitá nuance
Neříkat „UDF jsou zlo“.
Lepší:
* UDF jsou někdy nutné
* ale měly by být spíš poslední možnost než první reflex

### Praktická rada
Pořadí preferencí:
1. built-in Spark funkce
2. SQL výraz
3. Pandas UDF, pokud dává smysl
4. obyčejná Python UDF jako fallback

---

# 7) Úložiště a formáty: klíč k rychlosti

## 7a) Parquet

### Hlavní message
Parquet je pro Spark skoro přirozený jazyk dat.

### Co říct
* Sloupcový formát
* Výhody:
  * čteme jen potřebné sloupce
  * lepší komprese
  * vhodné pro analytiku
  * metadata pomáhají s pruningem
* Oproti CSV:
  * CSV je jednoduché, ale analyticky neefektivní
  * chybí typy
  * čte se zbytečně moc dat

### Jednoduchá formulace
**„Když potřebuju jen dva sloupce z padesáti, Parquet mi dovolí nečíst zbytek.“**

---

## 7b) Partitioning dat na storage

### Hlavní message
Nejde jen o partitiony uvnitř Spark execution. Důležité je i to, jak jsou data rozložená na storage.

### Co říct
* Typicky partitionujeme podle:
  * data
  * země
  * tenant
  * jiného často filtrovaného klíče
* Když filtr odpovídá partitioningu, Spark může přeskočit velkou část souborů.
* Špatný partitioning může výkon zhoršit:
  * příliš mnoho malých souborů
  * příliš vysoká kardinalita
  * nerovnoměrné rozložení

### Praktická rada
Partitioning je mocný, ale není zadarmo. Je to design decision, ne checkbox.

---

## 7c) Delta Lake

### Hlavní message
Delta Lake přidává databázové vlastnosti nad souborovým světem.

### Co říct
* Nad „hloupými“ soubory přidává:
  * transakční log
  * ACID vlastnosti
  * verzování
  * time travel
  * schema enforcement / evolution
* To je důležité, protože čistý data lake ze souborů může být:
  * křehký
  * nekonzistentní
  * těžko spravovatelný

### Jednoduchá formulace
**„Delta Lake je pokus dostat část komfortu databáze do světa souborů.“**

### Poznámka
Pokud bude demo zapisovat do Delty, je dobré to zmínit jako praktický bridge mezi teorií a ukázkou.

---

## 7d) Small files problem

### Hlavní message
Ve Spark světě není problém jen „moc dat“, ale i „moc malých souborů“.

### Co říct
* Každý soubor má overhead:
  * metadata
  * plánování tasků
  * otevření / čtení
* Tisíce nebo miliony malých souborů umí výkon výrazně zhoršit.
* Proto se řeší:
  * compaction
  * optimalizace layoutu
  * rozumná velikost output souborů

### Praktická pointa
Tohle je dobrý „seniornější“ detail, který můžeš zmínit, pokud bude čas nebo dotaz.

---

# 8) PySpark specifika: Python vs JVM a Arrow

## 8a) Co je PySpark

### Hlavní message
PySpark není samostatný engine. Je to Python rozhraní ke Spark engine.

### Co říct
* Spark engine historicky žije hlavně v JVM.
* PySpark umožňuje ovládat Spark z Pythonu.
* To je skvělé pro Python publikum, ale přináší to i hranici mezi dvěma runtime světy.

### Jednoduchá formulace
**„PySpark je Python volant, ale motor je jinde.“**

---

## 8b) Proč byl Python bridge historicky bolestivý

### Co říct
* Přechod dat mezi JVM a Pythonem býval drahý.
* To byl jeden z důvodů, proč starší PySpark působil těžkopádně.
* Proto je důležité:
  * držet co nejvíc logiky v nativních Spark operacích
  * minimalizovat zbytečné přechody mezi světy

---

## 8c) PyArrow – neviditelné lepidlo

### Hlavní message
Arrow výrazně zlepšil interoperabilitu mezi Spark a Python ekosystémem.

### Co říct
* Arrow je standard pro sloupcovou reprezentaci dat v paměti.
* Pomáhá efektivněji předávat data mezi JVM a Python světem.
* Díky tomu jsou použitelné věci jako:
  * Pandas UDF
  * efektivnější konverze do pandas
  * lepší interoperabilita s Python data stackem

### Pozor na formulaci
Není nutné zabíhat příliš hluboko do interních detailů.
Pro meetup stačí:
**„Arrow zmenšil cenu mostu mezi Sparkem a Pythonem.“**

---

# 9) Kdy Spark použít a kdy ne

## 9a) Kdy Spark dává smysl

### Spark použít, když:
* data jsou příliš velká pro jeden stroj
* výpočet je příliš pomalý na jednom stroji
* data už jsou v data lake / object storage
* potřebuješ robustní ETL / batch pipeline
* potřebuješ horizontální škálování
* potřebuješ fault tolerance a standardní distribuovaný engine

### Typické use-cases
* ETL nad velkými event daty
* join velkých tabulek
* batch feature engineering
* pravidelné datové pipeline
* transformace nad Parquet / Delta datasety

---

## 9b) Kdy Spark nepoužít

### Spark často nepoužívat, když:
* data se pohodlně vejdou na jeden stroj
* problém je malý nebo jednorázový
* potřebuješ velmi nízkou latenci na malých datech
* overhead clusteru je větší než samotný výpočet
* jde spíš o lokální exploraci než produkční distribuovaný job

### Jednoduchá formulace
**„Spark není kladivo na všechno. Je to nástroj pro konkrétní třídu problémů.“**

---

## 9c) Alternativy

### Polars
* nejlepší kandidát pro single-node analytiku v Pythonu
* rychlé, moderní, příjemné API

### DuckDB
* skvělé pro lokální analytiku
* SQL nad soubory
* velmi silné pro exploraci a menší pipeline

### PostgreSQL
* pořád výborné pro spoustu aplikací i reportingu
* často první věc, kterou má smysl zkusit

### Dask
* pokud chceš zůstat blízko Python / NumPy / pandas světu
* jiný trade-off než Spark

### Možný slide
Tabulka „nástroj vs typ problému“.

---

# 10) Moderní ergonomie: Marimo a Sail

## 10a) Marimo Notebook

### Hlavní message
Marimo může být zajímavý způsob, jak dělat demo a interaktivní práci čistěji než v klasických noteboocích.

### Co říct
* reaktivní model
* méně chaosu v pořadí buněk
* dobré pro ukázku workflow

### Poznámka
Tohle je spíš bonus / tooling vrstva, ne jádro přednášky.

---

## 10b) Sail

### Hlavní message
Sail je zajímavý signál, že Spark API a Spark-like způsob práce žije i mimo klasickou JVM implementaci.

### Co říct
* může být zajímavý pro demo
* ukazuje, že hodnota Sparku není jen v jedné konkrétní implementaci, ale i v API a execution modelu

### Pozor
Držet stručně. Pro začátečníky je to spíš „zajímavost navíc“ než klíčový koncept.

---

# 11) Návrh struktury slidů

Níže je záměrně delší seznam. Některé slidy lze přeskočit.

## Blok A — Proč Spark existuje
1. **Title slide**
2. **Jeden stroj je překvapivě silný**
   * PostgreSQL / Polars / DuckDB
3. **Kde jeden stroj přestává stačit**
   * RAM, CPU, čas, storage, concurrency
4. **Cloud a horizontální škálování**
5. **Jednovětá definice Sparku**

## Blok B — Mentální model Sparku
6. **Driver vs Executors**
7. **Partitions**
8. **OLTP vs OLAP**
9. **Proč v analytice často čteme hodně dat**
10. **Sekvenční čtení a throughput**

## Blok C — Distribuované počítání
11. **Historie: MapReduce**
12. **Average of averages je špatně**
13. **Co je shuffle**
14. **Které operace shuffle typicky vyvolají**

## Blok D — Jak Spark optimalizuje
15. **Lazy evaluation**
16. **Transformace vs akce**
17. **DAG / stages / tasks**
18. **Catalyst optimizer**
19. **Proč preferovat DataFrame / SQL**

## Blok E — Data layout
20. **Parquet**
21. **Partitioning na storage**
22. **Delta Lake**
23. **Small files problem**

## Blok F — PySpark specifika
24. **PySpark = Python API nad Sparkem**
25. **Proč jsou Python UDF dražší**
26. **Arrow jako most**
27. **Praktické doporučení: stay in DataFrame land**

## Blok G — Kdy ano / kdy ne
28. **Kdy Spark použít**
29. **Kdy Spark nepoužít**
30. **Alternativy: Polars / DuckDB / Dask / PostgreSQL**

## Blok H — Demo a závěr
31. **Co uvidíme v demu**
32. **Demo**
33. **Shrnutí**
34. **Q&A / backup slides**

---

# 12) Backup slides / opěrné body pro dotazy

## 12a) Co je to stage a task?
* **Stage** = větší kus plánu oddělený typicky shuffle hranicí
* **Task** = konkrétní jednotka práce nad partitionem

Jednoduchá formulace:
* stage = kapitola práce
* task = konkrétní úkol pro jednoho executora

---

## 12b) Co je data skew?
* Některé klíče mají mnohem víc dat než jiné.
* Jeden executor pak dostane neúměrně velkou práci.
* Výsledek:
  * pomalý job
  * stragglers
  * nevyužitý cluster

Příklad:
* `country` je OK
* `customer_id` s jedním obřím tenantem může být problém

---

## 12c) Broadcast join
* Když je jedna tabulka malá, Spark ji může rozkopírovat ke všem executorům.
* Tím se vyhne drahému shuffle velké tabulky.
* Praktická pointa:
  * join strategie hodně ovlivňuje výkon

---

## 12d) Cache / persist
* Má smysl, když dataset používáš opakovaně.
* Nemá smysl cacheovat všechno automaticky.
* Cache je trade-off:
  * paměť
  * znovupoužití
  * tlak na cluster

---

## 12e) Proč `collect()` může bolet
* Stáhne data na driver.
* To je v pohodě pro malé výsledky.
* Je to špatný nápad pro velké datasety.
* Praktická rada:
  * `show()` ano
  * `collect()` opatrně
  * velké výsledky raději zapisovat než tahat do notebooku

---

## 12f) Spark není databáze
Tohle může být častý dotaz nebo nejasnost.

Spark:
* neřeší primárně serving dotazů s nízkou latencí jako OLTP DB
* není storage vrstva
* je compute engine nad daty

---

# 13) Praktické formulace, které se hodí říct nahlas

* **„Spark není lepší pandas. Spark řeší jiný problém.“**
* **„Pokud se to vejde na jeden stroj, často bych Spark vůbec nevytahoval.“**
* **„Ve Sparku je drahý hlavně přesun dat, ne samotné sčítání.“**
* **„DataFrame API je místo, kde Spark umí být chytrý.“**
* **„Python UDF je někdy nutnost, ale ne ideální výchozí strategie.“**
* **„Parquet a Delta nejsou detail implementace. Jsou to zásadní části celého příběhu.“**
* **„Spark je engine. Data typicky bydlí jinde.“**

---

# 14) Rizika a čemu se vyhnout

## Nepřesnosti, které raději neříkat
* „Spark všechno drží v RAM.“
* „Spark zrychluje Python.“
* „Spark je databáze.“
* „UDF jsou vždy špatně.“
* „Polars je jen menší Spark.“
* „Spark je vždy nejlepší řešení pro velká data.“

## Lepší formulace
* Spark **umí efektivně plánovat distribuovaný výpočet**
* Spark **optimalizuje datové operace**
* Spark **často těží z in-memory zpracování, ale ne výhradně**
* Spark **má overhead, takže není vhodný na všechno**

---

# 15) Návrh dema

## Cíl dema
Ukázat malý, ale reprezentativní workflow:
1. načtení dat
2. jednoduchá filtrace
3. join
4. agregace
5. zápis výsledku

## Co během dema průběžně komentovat
* tady ještě jen skládám plán
* tady spouštím akci
* tady by mohl vzniknout shuffle
* tady je výhodné mít data v Parquet / Delta
* tady zůstávám v DataFrame API

## Co neukazovat, pokud není čas
* příliš mnoho setup detailů
* dlouhé vysvětlování cluster konfigurace
* příliš hluboké internals

---

# 16) Doporučené pořadí, pokud budeš chtít kratší verzi

## Krátká verze přednášky
Kdyby bylo potřeba zkrátit, nechal bych určitě:
1. jeden stroj vs více strojů
2. co je Spark
3. driver / executors / partitions
4. OLTP vs OLAP
5. average example
6. shuffle
7. lazy evaluation
8. DataFrame / SQL > UDF
9. Parquet / Delta
10. kdy Spark použít a kdy ne
11. demo

## Co lze snadno zkrátit nebo přeskočit
* historické detaily Hadoopu
* hlubší Arrow internals
* Sail
* small files problem
* broadcast join
* cache / persist

---

# 17) Závěr

## Finální message
**Spark je standardní odpověď na otázku: co když už jeden stroj nestačí?**

Ale stejně důležité je dodat:
**Když jeden stroj stačí, často existuje jednodušší a lepší nástroj.**

To je podle mě nejpoctivější a pro PyVo publikum nejcennější framing.

---

# 18) Krátké shrnutí pro poslední slide

* Spark = distribuovaný výpočetní engine
* PySpark = Python API nad Sparkem
* základní mentální model:
  * driver
  * executors
  * partitions
  * shuffle
* nejlepší výsledky:
  * DataFrame / SQL
  * Parquet / Delta
* Spark používat tehdy, když:
  * jeden stroj nestačí
  * nebo data už žijí v distribuovaném světě

---

# 19) Poznámky k tónu přednášky

* Pro PyVo publikum bude fungovat pragmatický tón:
  * ne „Spark je úžasný“
  * ale „Spark řeší konkrétní třídu problémů“
* Důvěryhodnost zvýší:
  * explicitní zmínka, kdy Spark nepoužít
  * srovnání s Polars / DuckDB
  * praktické performance heuristiky
* Pokud budeš chtít působit velmi srozumitelně, opakuj několikrát:
  * jeden stroj vs více strojů
  * lokální práce vs shuffle
  * DataFrame API vs Python UDF

---

# 20) Jednověté odpovědi na možné dotazy

## „Je Spark databáze?“
Ne, Spark je compute engine nad daty, která typicky leží jinde.

## „Je Spark lepší než Polars?“
Ne obecně. Polars je skvělý na jednom stroji, Spark na clusteru.

## „Proč je PySpark někdy pomalý?“
Často kvůli shuffle, špatnému layoutu dat, malým souborům nebo úniku do Python UDF.

## „Musím rozumět clusterům, abych použil Spark?“
Na začátek stačí základní mentální model driver / executors / partitions.

## „Je SQL ve Sparku OK?“
Ano, nejen OK — často je to velmi dobrá volba.

## „Kdy bych Spark nevytahoval?“
Když se problém pohodlně vejde na jeden stroj a nepotřebuješ distribuovaný execution model.

---