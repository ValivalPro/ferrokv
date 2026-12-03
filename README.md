# ferrokv

Moteur de stockage clé-valeur persistant basé sur un **LSM-tree**, écrit from scratch en Rust, **sans aucune dépendance externe**.

Le projet reprend les mêmes idées que RocksDB, LevelDB ou le moteur de stockage de Cassandra : write-ahead log, memtable, SSTables immuables, filtres de Bloom et compaction.

## Fonctionnalités

- `GET` / `SET` / `DEL` et scans de plages triés (`SCAN start end`)
- **Durabilité** : chaque écriture passe d'abord par un write-ahead log protégé par un checksum CRC32
- **Récupération après crash** : le log est rejoué au démarrage et un enregistrement à moitié écrit est détecté puis ignoré
- **SSTables** : fichiers triés et immuables, avec un index clairsemé et un filtre de Bloom
- **Compaction** : fusion k-way des SSTables, suppression des valeurs écrasées et des tombstones
- **Transactions atomiques** : `BEGIN` / `COMMIT` / `ROLLBACK`, appliquées en un seul enregistrement du log
- **Serveur TCP** multi-clients, compatible `nc` / `telnet`
- **Benchmark** intégré

## Architecture

```
                 write                                read
                   │                                    │
                   ▼                                    ▼
          ┌─────────────────┐                 ┌──────────────────┐
          │ Write-Ahead Log │                 │     MemTable     │ ◄── 1. RAM
          └────────┬────────┘                 └────────┬─────────┘
                   ▼                                   │ absente
          ┌─────────────────┐                          ▼
          │    MemTable     │                 ┌──────────────────┐
          │ (BTreeMap trié) │                 │  Filtre de Bloom │ ◄── 2. évite
          └────────┬────────┘                 └────────┬─────────┘     les accès disque
                   │ pleine → flush                    │ peut-être
                   ▼                                   ▼
   ┌──────────┐ ┌──────────┐ ┌──────────┐     ┌──────────────────┐
   │ SSTable  │ │ SSTable  │ │ SSTable  │     │ Index clairsemé  │ ◄── 3. une seule
   └────┬─────┘ └────┬─────┘ └────┬─────┘     │  + lecture bloc  │     lecture disque
        └────────────┼────────────┘           └──────────────────┘
                     ▼ compaction (k-way merge)
               ┌──────────┐
               │ SSTable  │
               └──────────┘
```

### Modules

| Fichier | Rôle |
|---|---|
| `src/wal.rs` | Write-ahead log : enregistrements `[crc32][len][batch]`, rejeu et troncature de la fin corrompue |
| `src/memtable.rs` | Table en mémoire triée (`BTreeMap`) avec estimation de sa taille |
| `src/sstable.rs` | Écriture et lecture des SSTables, index clairsemé, itérateur |
| `src/bloom.rs` | Filtre de Bloom (double hachage FNV-1a + SplitMix64) |
| `src/merge.rs` | Fusion k-way par tas binaire, où la source la plus récente l'emporte |
| `src/manifest.rs` | Liste des SSTables vivantes, mise à jour atomique par `rename` |
| `src/db.rs` | Orchestration : écritures, lectures, flush, compaction, statistiques |
| `src/batch.rs` | `WriteBatch` : groupe d'opérations atomiques |
| `src/codec.rs` | CRC32, encodage binaire little-endian |
| `src/session.rs`, `src/main.rs` | Protocole texte, REPL, serveur TCP, benchmark |

### Format d'une SSTable

```
┌──────────────────────────────────────────────────────────┐
│ entrées : [klen u32][key][flag u8][vlen u32][value] ...  │  flag 0 = tombstone
├──────────────────────────────────────────────────────────┤
│ index : une clé sur 16 → offset dans le fichier          │
├──────────────────────────────────────────────────────────┤
│ filtre de Bloom                                          │
├──────────────────────────────────────────────────────────┤
│ footer (56 octets) : offsets, tailles, nombre d'entrées, │
│ crc32 des métadonnées, magic number                      │
└──────────────────────────────────────────────────────────┘
```

### Garanties en cas de crash

| Moment du crash | Résultat au redémarrage |
|---|---|
| Pendant l'écriture dans le WAL | L'enregistrement incomplet échoue au contrôle CRC et il est ignoré, le reste est rejoué |
| Pendant l'écriture d'une SSTable | Le fichier `.tmp` est supprimé, les données sont toujours dans le WAL |
| Après la SSTable, avant le manifest | La SSTable orpheline est supprimée, le WAL est rejoué |
| Après le manifest, avant le vidage du WAL | Le WAL est rejoué une seconde fois, ce qui est sans effet car l'opération est idempotente |
| Pendant une compaction | L'ancien manifest reste valide et les fichiers partiels sont nettoyés |

Par défaut, les écritures sont envoyées au système d'exploitation à chaque opération. Elles survivent donc à un `kill -9`. L'option `--sync` ajoute un `fsync` après chaque écriture pour survivre aussi à une coupure de courant, au prix des performances.

## Utilisation

```bash
cargo build --release

./target/release/ferrokv
./target/release/ferrokv --dir ./mes-donnees serve 127.0.0.1:7878
./target/release/ferrokv bench 200000
```

### Exemple de session

```
ferrokv> SET user:1 Alice
OK
ferrokv> SET user:2 Bob
OK
ferrokv> BEGIN
OK
ferrokv> SET user:3 Carl
QUEUED
ferrokv> DEL user:1
QUEUED
ferrokv> COMMIT
OK (2 operations)
ferrokv> SCAN user:
1) user:2 = Bob
2) user:3 = Carl
ferrokv> STATS
memtable: 3 entries, 128 bytes
...
```

### Depuis un autre terminal

```bash
nc 127.0.0.1 7878
```

### Comme bibliothèque

```rust
use ferrokv::{Db, WriteBatch};

let mut db = Db::open("data")?;
db.put("hello", "world")?;
assert_eq!(db.get("hello")?, Some(b"world".to_vec()));

let mut batch = WriteBatch::new();
batch.put("a", "1").delete("hello");
db.write(&batch)?;

for (key, value) in db.scan("a", None, 100)? {
    println!("{:?} = {:?}", key, value);
}
```

## Démo de récupération après crash

```bash
./target/release/ferrokv --dir /tmp/demo serve &
printf 'SET survivor yes\n' | nc -q1 127.0.0.1 7878
kill -9 %1
./target/release/ferrokv --dir /tmp/demo
ferrokv> GET survivor
yes
```

## Tests

```bash
cargo test
```

Les tests couvrent notamment :
- le rejeu du WAL après redémarrage et la tolérance à une fin de fichier corrompue
- le flush en SSTables et la relecture après réouverture
- la compaction : suppression des tombstones et des anciennes versions
- les scans fusionnant la memtable et plusieurs SSTables
- l'atomicité des `WriteBatch`
- un test aléatoire de 6 000 opérations comparé à un modèle `BTreeMap`, avec des réouvertures en cours de route

## Limites connues et pistes

- Compaction « tout-en-un » et synchrone : un vrai moteur utilise des niveaux (leveled compaction) et un thread en arrière-plan
- Les écritures sont sérialisées par un verrou global
- Pas de compression des blocs ni de cache de blocs
- Pas d'isolation MVCC : les transactions sont atomiques mais les lectures ne voient pas un instantané
- Le protocole texte ne gère pas les clés contenant des espaces

## Licence

MIT
