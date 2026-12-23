# TP6 : GraphX, expliqué de A à Z

> Module : Écosystème Big Data 2 (EMSI)
> Énoncé : [tp6_graphx_nonc.md](tp6_graphx_nonc.md)
> Projet réalisé : [spark_project2/](spark_project2/)

---

## 0. Ce qu'il y a dans le dossier

```
tp6/
├── books_nodes.csv                 105 livres : id;titre;idéologie
├── books_edges.csv                 441 citations : idCitant idCité
├── comprendre.md                   ce fichier
└── spark_project2/                 le projet Maven du TP
    ├── pom.xml                     dépendances Spark 3.5.0 / Scala 2.13
    ├── .run/App.run.xml            config d'exécution IntelliJ (options JVM incluses)
    ├── .run/Books.run.xml          idem pour l'exercice
    └── src/main/
        ├── resources/log4j2.properties     niveau des messages de Spark
        └── scala/org/example/
            ├── App.scala           partie 2 : premier graphe
            └── Books.scala         partie 3 : exercice sur les livres
```

**Pour lancer :** ouvre `spark_project2` dans IntelliJ (`File > Open`, choisir le dossier, puis « Trust project »). Laisse Maven charger les dépendances, puis choisis `App` ou `Books` en haut à droite et clique sur ▶.

L'énoncé place le projet dans `C:\TP\GraphX`. Je l'ai mis dans `tp6/`, à côté des fichiers CSV. Ça ne change rien au code, sauf le chemin des fichiers (voir la partie 3).

---

## 1. C'est quoi GraphX ?

**GraphX** est la bibliothèque de Spark pour les **graphes**. Un graphe, ce sont :
- des **sommets** (*vertices*), ici des livres ou des personnes ;
- des **arêtes** (*edges*), ici des liens **orientés** d'un sommet vers un autre (« A cite B »).

GraphX parle de **graphe de propriétés** : chaque sommet et chaque arête porte une valeur libre (un titre, une idéologie, l'étiquette `"CITER"`…).

### GraphX ou GraphFrames (TP5) ?

| | GraphX (TP6) | GraphFrames (TP5) |
|---|---|---|
| Basé sur | **RDD** | **DataFrames** |
| Langages | Scala, Java | Python, Scala, SQL |
| Inclus dans Spark | oui (`spark-graphx`) | non (package externe) |
| Identifiant d'un sommet | un `Long` (`VertexId`) obligatoire | colonne `id`, de n'importe quel type |
| Recherche de motifs (`find`) | non | oui |
| PageRank, composantes, triangles | oui | oui |

### Les briques de GraphX

| Élément | Type Scala | Contenu |
|---|---|---|
| Sommets | `RDD[(VertexId, A)]` | `(id, attribut)`, par exemple `(0L, ("1000 Years for Revenge", "neutral"))` |
| Arêtes | `RDD[Edge[B]]` | `Edge(srcId, dstId, attribut)`, par exemple `Edge(1L, 0L, "CITER")` |
| Graphe | `Graph[A, B]` | `Graph(sommets, arêtes)` |
| Triplet | `EdgeTriplet[A, B]` | une arête **avec** les attributs de ses deux sommets : `srcAttr`, `attr`, `dstAttr` |

`VertexId` est simplement un alias de `Long`. Les identifiants doivent donc être des nombres, d'où le `toLong` à la lecture des fichiers.

---

## 2. Partie 1 : le projet sous IntelliJ, étape par étape

### Pourquoi Maven ?
Maven télécharge tout seul les bibliothèques (Spark, Scala…) déclarées dans `pom.xml`, et compile le projet. Sans lui, il faudrait ajouter à la main des centaines de fichiers `.jar`.

### L'archétype `scala-archetype-simple`
C'est un **modèle de projet** très ancien : il génère un projet en **Scala 2.8.0**, avec des tests JUnit et specs. On l'adapte donc :

| Modification | Pourquoi |
|---|---|
| `scala.version` → `2.13.8` | Spark 3.5.0 est compilé pour Scala 2.13. Mélanger deux versions provoque `NoSuchMethodError` ou `ClassNotFoundException`. |
| Supprimer `junit`, `specs`, `testSourceDirectory`, le dossier `test` | Les tests générés sont écrits pour Scala 2.8 et ne compilent plus. |
| Supprimer les `<args>` (`-make:transitive`…) | Ces options n'existent plus dans les compilateurs Scala récents. |
| Ajouter `spark-core_2.13`, `spark-sql_2.13`, `spark-graphx_2.13` | Le moteur Spark, `SparkSession`, et GraphX. **Le suffixe `_2.13` doit être égal à la version de Scala.** |
| Retirer `<scope>provided</scope>` | `provided` veut dire « fourni par le cluster au moment de l'exécution ». Lancé depuis IntelliJ, il n'y a pas de cluster, donc Spark serait absent : `NoClassDefFoundError`. |

J'ai aussi supprimé la dépendance `scalatest` du modèle (même raison que `junit`). L'énoncé ne la cite pas, peut-être parce que la version de l'archétype proposée par IntelliJ ne la contient pas.

### ⚠️ Correction ajoutée : `slf4j-api` 2.0.7
En lançant le projet tel que l'énoncé le décrit, Spark affiche :

```
SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
SLF4J: Defaulting to no-operation (NOP) logger implementation
```

et **plus aucun message de Spark** n'apparaît, même les erreurs. `log4j2.properties` est ignoré.

**Cause :** deux bibliothèques demandent `slf4j-api` dans des versions différentes : `avro` veut la 1.7.36, Spark la 2.0.7. Maven garde celle qui est **la plus proche de ton projet dans l'arbre des dépendances**, donc la 1.7.36. Or le pont vers Log4j 2 fourni par Spark (`log4j-slf4j2-impl`) ne fonctionne qu'avec la 2.x.

**Solution :** déclarer soi-même `slf4j-api` 2.0.7 dans le `pom.xml`. Une dépendance déclarée directement est toujours prioritaire. Après correction, on voit bien les messages au format demandé :

```
15:26:47 WARN  NativeCodeLoader:60 - Unable to load native-hadoop library for your platform...
```

On peut le vérifier avec `mvn dependency:tree -Dincludes=org.slf4j`.

### Les options de la JVM
Depuis Java 17, les paquets internes du JDK (`sun.nio.ch`, `java.nio`…) sont fermés aux bibliothèques. Spark en a besoin pour gérer sa mémoire. Les options `--add-opens` et `--add-exports` les rouvrent.

Je l'ai testé : sans elles, le programme plante tout de suite avec

```
java.lang.IllegalAccessError: class org.apache.spark.storage.StorageUtils$ ...
cannot access class sun.nio.ch.DirectBuffer (in module java.base)
because module java.base does not export sun.nio.ch to unnamed module
```

`spark-submit` et `spark-shell` les ajoutent automatiquement. IntelliJ ne le fait pas, donc il faut les mettre dans la configuration d'exécution. Les fichiers `.run/App.run.xml` et `.run/Books.run.xml` les contiennent déjà : IntelliJ les détecte à l'ouverture du projet.

### `log4j2.properties`
Spark est très bavard (des dizaines de lignes `INFO` à chaque lancement). Ce fichier règle le niveau sur `warn` : seuls les avertissements et les erreurs s'affichent.

| Ligne | Rôle |
|---|---|
| `rootLogger.level = warn` | n'afficher que WARN et ERROR |
| `appender.console.*` | écrire dans la console |
| `layout.pattern = %d{HH:mm:ss} %-5p %c{1}:%L - %m%n` | format : heure, niveau, classe:ligne, message |

Les anciennes lignes `log4j.rootLogger=...` (Log4j 1) sont **ignorées** par Log4j 2.

### Le message `winutils.exe`
```
WARN Shell - Did not find winutils.exe ... HADOOP_HOME and hadoop.home.dir are unset
```
C'est normal sous Windows : Hadoop cherche un outil Windows qui ne sert que pour écrire des fichiers. Ce TP ne fait que lire, donc on peut l'ignorer.

---

## 3. Partie 2 : le premier graphe ([App.scala](spark_project2/src/main/scala/org/example/App.scala))

```scala
val spark = SparkSession.builder().master("local").appName("Exemple Spark GraphX").getOrCreate()
val sc = spark.sparkContext
```
- `master("local")` : Spark tourne dans le programme lui-même, sans cluster.
- GraphX travaille avec des **RDD** : il faut donc le `SparkContext` (`sc`), pas seulement la `SparkSession`.

```scala
val users: RDD[(VertexId, (String, String))] = sc.parallelize(Seq((3L, ("rxin", "student")), ...))
val edges: RDD[Edge[String]] = sc.parallelize(Seq(Edge(3L, 7L, "collab"), ...))
val graph = Graph(users, edges)
```
- `parallelize` transforme une liste Scala en RDD.
- Le `L` de `3L` indique un `Long` (obligatoire pour un `VertexId`).

Le graphe obtenu :

```
 istoica(2) ──colleague──► franklin(5) ──advisor──► rxin(3)
                                │                     │
                                PI                  collab
                                ▼                     │
                           jgonzal(7) ◄───────────────┘
```

```scala
graph.vertices.filter { case (id, (name, pos)) => pos == "postdoc" }.count()   // 1
```
`case (id, (name, pos))` découpe chaque sommet en ses morceaux (*pattern matching*). Seul `jgonzal` est postdoc.

**Résultat obtenu :**
```
(3,(rxin,student))
(7,(jgonzal,postdoc))
(5,(franklin,prof))
(2,(istoica,prof))
Edge(2,5,colleague)
Edge(3,7,collab)
Edge(5,3,advisor)
Edge(5,7,PI)
1
```
L'ordre des arêtes peut différer de l'énoncé. `foreach(println)` s'exécute sur les partitions, sans ordre garanti. Pour un ordre fixe : `collect().sortBy(...)`.

**Exemples du cours ajoutés** (« tester quelques exemples du cours ») :

| Code | Résultat |
|---|---|
| `graph.edges.filter(e => e.srcId > e.dstId).count()` | 1 (seule `5→3`) |
| `graph.triplets.map(t => t.srcAttr._1 + " est le " + t.attr + " de " + t.dstAttr._1)` | `franklin est le advisor de rxin`… |
| `graph.inDegrees` | degré entrant : 7 → 2, 3 → 1, 5 → 1 (2 n'apparaît pas : 0) |

---

## 4. Partie 3 : l'exercice sur les livres ([Books.scala](spark_project2/src/main/scala/org/example/Books.scala))

### Les données
- **105 livres** sur la politique américaine (vers 2004) : 49 `conservative`, 43 `liberal`, 13 `neutral`.
- **441 citations** : la ligne `3 1` veut dire « le livre 3 cite le livre 1 ».

### Question 1 : créer le graphe

```scala
val livres: RDD[(VertexId, (String, String))] = sc.textFile(dossier + "/books_nodes.csv")
  .map(_.trim).filter(_.nonEmpty)
  .map { ligne =>
    val c = ligne.split(";")
    (c(0).trim.toLong, (c(1).trim, c(2).trim))
  }

val citations: RDD[Edge[String]] = sc.textFile(dossier + "/books_edges.csv")
  .map(_.trim).filter(_.nonEmpty)
  .map { ligne =>
    val c = ligne.split("\\s+")
    Edge(c(0).toLong, c(1).toLong, "CITER")
  }

val graphe = Graph(livres, citations)
```

| Détail | Pourquoi |
|---|---|
| `split(";")` / `split("\\s+")` | Les nœuds sont séparés par `;`, les arêtes par un espace. `split` prend une **expression régulière** : `\\s+` veut dire « un ou plusieurs espaces ». |
| `trim` | ⚠️ **Piège :** les fichiers ont des fins de ligne Windows (`\r\n`). Sans `trim`, la dernière colonne vaut `"neutral\r"`, et le filtre `== "neutral"` de la question 3 ne trouve **aucun** livre. |
| `filter(_.nonEmpty)` | ignore une éventuelle ligne vide en fin de fichier |
| `dossier = ".."` | IntelliJ lance le programme depuis `spark_project2/`, et les CSV sont un niveau au-dessus. On peut passer un autre dossier en argument du programme. |

**Résultat :** 105 livres, 441 citations.
```
Bush vs. the Beltway --CITER--> 1000 Years for Revenge
Losing Bin Laden --CITER--> Bush vs. the Beltway
```

### Question 2 : PageRank

**L'idée :** un livre est important s'il est cité par **des livres eux-mêmes importants**. C'est l'algorithme du classement de Google.
- Chaque livre partage son rang entre les livres qu'il cite.
- On recommence jusqu'à ce que les rangs ne bougent plus.
- Avec une probabilité de 15 % (*reset probability*), on « saute » vers un livre au hasard. C'est ce qui évite que tout le rang reste bloqué dans un coin du graphe.

```scala
val rangs = graphe.pageRank(0.0001).vertices        // RDD[(VertexId, Double)]
val rangsAvecTitre = graphe.vertices.join(rangs)
  .map { case (id, ((titre, _), rang)) => (id, titre, rang) }
  .sortBy(_._3, ascending = false)
```
- `0.0001` est la **tolérance** : on s'arrête quand plus aucun rang ne varie de plus de 0,0001.
- `pageRank` ne renvoie que `(id, rang)`. Pour avoir le titre, on fait un `join` avec les sommets du graphe sur l'`id`.
- `_` dans `(titre, _)` ignore l'idéologie.

**Résultat (10 premiers) :**

| id | PageRank | Titre |
|---|---|---|
| 0 | 12,46 | 1000 Years for Revenge |
| 3 | 8,77 | Losing Bin Laden |
| 8 | 4,78 | A National Party No More |
| 1 | 4,66 | Bush vs. the Beltway |
| 4 | 3,66 | Sleeping With the Devil |
| 9 | 3,52 | Bush Country |
| 30 | 2,96 | The Price of Loyalty |
| 2 | 2,70 | Charlie Wilson's War |
| 7 | 2,30 | Ghost Wars |
| 66 | 2,08 | The Great Unraveling |

Le livre 0 est cité par beaucoup de livres, dont le 3, lui-même très bien classé. Il reçoit donc beaucoup de rang. Les valeurs n'ont pas d'unité : seul l'**ordre** compte.

### Question 3 : sous-graphe des livres `neutral`

```scala
val neutres = graphe.subgraph(vpred = (id, attr) => attr._2 == "neutral")
```
- `vpred` (*vertex predicate*) : condition sur les **sommets**. `attr` vaut `(titre, idéologie)`, donc `attr._2` est l'idéologie.
- Il existe aussi `epred` pour filtrer les **arêtes** (par exemple `epred = t => t.attr == "CITER"`).
- Une arête n'est gardée que si **ses deux extrémités** sont gardées.

**Résultat :** 13 livres et seulement 9 citations entre eux. Les livres neutres citent surtout des livres non neutres.
```
Sleeping With the Devil --CITER--> 1000 Years for Revenge
Why America Slept --CITER--> 1000 Years for Revenge
Empire --CITER--> Colossus
...
```

### Question 4 : triangles

Un **triangle**, ce sont 3 livres reliés deux à deux (A–B, B–C, C–A). Beaucoup de triangles autour d'un livre veulent dire qu'il est au cœur d'un groupe très soudé.

```scala
val triangles = graphe.triangleCount().vertices    // RDD[(VertexId, Int)]
```
- Le **sens des arêtes est ignoré** : « A cite B » compte comme un lien entre A et B.
- Chaque livre reçoit le nombre de triangles **auxquels il participe**. Un triangle est donc compté 3 fois, une fois par sommet : le total est `somme / 3`.

**Résultat :**

| id | Triangles | Titre |
|---|---|---|
| 8 | 76 | A National Party No More |
| 84 | 76 | Bushwhacked |
| 12 | 70 | Off with Their Heads |
| 73 | 66 | Big Lies |
| 72 | 59 | American Dynasty |

**560 triangles** au total. J'ai recalculé ces chiffres en Python, sans Spark, et j'obtiens les mêmes.

### Question 5 : combien de clusters ?

```scala
val composantes = graphe.connectedComponents().vertices   // RDD[(VertexId, VertexId)]
val nbClusters = composantes.map(_._2).distinct().count()
```
- Une **composante connexe** est un groupe de livres où l'on peut aller de n'importe quel livre à n'importe quel autre en suivant les citations, **sans tenir compte du sens**.
- Chaque livre reçoit comme étiquette **le plus petit id de sa composante**. Le nombre d'étiquettes différentes donne le nombre de clusters.

**Résultat : 1 seul cluster**, de 105 livres (étiquette 0). Tous les livres sont reliés entre eux, directement ou non. Résultat vérifié aussi en Python.

> Si l'on voulait des groupes selon le sens des citations, il faudrait `stronglyConnectedComponents(nbIterations)`. Pour des « communautés » à l'intérieur d'un graphe connexe, il y a `LabelPropagation.run(graphe, nbIterations)`.

---

## 5. Pièges à retenir

| Piège | Symptôme | Solution |
|---|---|---|
| Version Scala différente du suffixe `_2.13` | `NoSuchMethodError`, `ClassNotFoundException` | `scala.version` 2.13.x avec les jars `_2.13` |
| `<scope>provided</scope>` gardé | `NoClassDefFoundError: org/apache/spark/...` | le supprimer pour lancer depuis IntelliJ |
| Options JVM oubliées | `IllegalAccessError ... sun.nio.ch` | ajouter les `--add-opens` dans la configuration d'exécution |
| `slf4j-api` 1.7 choisi par Maven | `SLF4J: Defaulting to no-operation (NOP) logger`, plus aucun message | déclarer `slf4j-api` 2.0.7 |
| Syntaxe Log4j 1 dans `log4j2.properties` | réglages ignorés | `rootLogger.level = warn` |
| Fins de ligne `\r\n` | filtre `== "neutral"` vide, ou `NumberFormatException: "0\r"` | `trim` |
| Ids en `Int` ou en texte | erreur de type | `toLong` (`VertexId` = `Long`) |
| Oublier qu'un triangle compte 3 fois | total multiplié par 3 | diviser la somme par 3 |
| Lire les composantes comme orientées | mauvais nombre de clusters | `connectedComponents` ignore le sens |

---

## 6. Questions probables à l'oral

- **Quelle différence entre GraphX et GraphFrames ?** GraphX est basé sur les RDD et utilisable en Scala uniquement. GraphFrames est basé sur les DataFrames, utilisable en Python, et sait chercher des motifs.
- **Qu'est-ce qu'un triplet ?** Une arête avec les attributs de ses deux sommets.
- **Que fait `subgraph` des arêtes dont un sommet est supprimé ?** Il les supprime.
- **Pourquoi PageRank a-t-il besoin d'une tolérance ?** C'est un calcul répété : on s'arrête quand les rangs ne bougent presque plus.
- **Pourquoi un seul cluster ici ?** Tous les livres sont reliés par une chaîne de citations, sans tenir compte du sens.
- **Pourquoi Scala 2.13 ?** Parce que les jars Spark 3.5.0 utilisés sont compilés pour Scala 2.13.
