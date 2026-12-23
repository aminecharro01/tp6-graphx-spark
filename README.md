# TP6 : Spark GraphX (Scala, Maven, IntelliJ IDEA)

Graphes avec **Apache Spark GraphX** : un premier graphe de propriétés, puis l'analyse d'un graphe de citations entre 105 livres (PageRank, sous-graphe, triangles, composantes connexes).

Module Écosystème Big Data 2, EMSI.

| Outil | Version |
|---|---|
| Java (JDK) | **17** |
| Scala | 2.13.8 (téléchargé par Maven) |
| Spark (core, sql, graphx) | 3.5.0 (téléchargé par Maven) |
| Maven | 3.x (celui inclus dans IntelliJ suffit) |
| IntelliJ IDEA | Community ou Ultimate, avec le plugin **Scala** |

Pas besoin d'installer Spark, Hadoop ni Scala : Maven télécharge tout.

---

## Contenu du dépôt

```
.
├── README.md                     ce guide
├── comprendre.md                 explication complète du TP (concepts, code, résultats, pièges)
├── tp6_graphx_nonc.md            énoncé du TP
├── books_nodes.csv               105 livres : id;titre;idéologie
├── books_edges.csv               441 citations : idCitant idCité
└── spark_project2/               le projet Maven à ouvrir dans IntelliJ
    ├── pom.xml
    ├── .run/                     configurations d'exécution IntelliJ (App, Books)
    └── src/main/
        ├── resources/log4j2.properties
        └── scala/org/example/
            ├── App.scala         partie 2 : premier graphe
            └── Books.scala       partie 3 : exercice sur les livres
```

> Garde cette structure : `Books.scala` lit les CSV dans le dossier **parent** de `spark_project2`.

---

## 1. Installer les prérequis

1. **JDK 17** : par exemple [Eclipse Temurin 17](https://adoptium.net/temurin/releases/?version=17) ou Oracle JDK 17.
   Vérifier dans un terminal : `java -version` doit afficher `17.x`.
   Spark 3.5.0 ne supporte officiellement que Java 8, 11 et 17 : évite Java 21 ou plus.
2. **IntelliJ IDEA** : [jetbrains.com/idea](https://www.jetbrains.com/idea/download/). La version Community, gratuite, suffit.
3. **Plugin Scala** : sur l'écran d'accueil d'IntelliJ, `Plugins → Marketplace → « Scala » (JetBrains) → Install`, puis redémarrer IntelliJ.
4. **Git**, pour cloner le dépôt (ou bouton `Code → Download ZIP` sur GitHub).

---

## 2. Récupérer le projet

```bash
git clone https://github.com/aminecharro01/tp6-graphx-spark.git
cd tp6-graphx-spark
```

---

## 3. Ouvrir le projet dans IntelliJ

1. `File → Open…`, puis choisir le dossier **`spark_project2`** (celui qui contient `pom.xml`), et non le dossier racine du dépôt.
2. Répondre **Trust Project**.
3. IntelliJ détecte Maven et télécharge les dépendances : la barre en bas affiche la progression. La première fois, Spark pèse environ **300 Mo**, donc compte quelques minutes.
   Si rien ne se passe : clic droit sur `pom.xml → Maven → Sync Project` (ou `Reload Project`).
4. Choisir le JDK 17 : `File → Project Structure → Project → SDK → 17`. **Indispensable** : avec un JDK plus récent (21, 25…), la compilation échoue.
   Vérifier aussi que Maven l'utilise : `Settings → Build, Execution, Deployment → Build Tools → Maven → Runner → JRE` = `Use Project JDK`.
   S'il n'est pas dans la liste : `Add SDK → JDK…` et pointer le dossier d'installation, par exemple `C:\Program Files\Java\jdk-17`.
5. Si IntelliJ affiche « No Scala SDK in module », cliquer sur `Setup Scala SDK` et choisir **2.13.8**. En général, Maven s'en charge seul.

---

## 4. Lancer les programmes

Deux configurations sont déjà fournies (dossier `.run/`) et apparaissent en haut à droite d'IntelliJ :

| Configuration | Classe | Ce qu'elle fait |
|---|---|---|
| **App** | `org.example.App` | partie 2 : premier graphe (4 personnes, 4 relations) |
| **Books** | `org.example.Books` | partie 3 : graphe des livres, questions 1 à 5 |

Choisir la configuration, puis cliquer sur **▶** (ou `Maj + F10`).

Elles contiennent déjà les **options de la JVM** obligatoires avec Java 17 :

```text
--add-exports java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
```

<details>
<summary>Si les configurations n'apparaissent pas : les créer à la main</summary>

1. `Run → Edit Configurations… → + → Application`
2. **Name** : `Books` ; **Build and run** : `java 17`, module `spark_project2` ; **Main class** : `org.example.Books`
3. `Modify options → Add VM options`, puis coller la ligne ci-dessus.
4. **Working directory** : le dossier `spark_project2`.
5. `OK`. Faire de même pour `App` avec `org.example.App`.

</details>

### Résultat attendu de `App`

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

L'ordre des lignes peut varier d'une exécution à l'autre.

### Résultat attendu de `Books`

| Question | Résultat |
|---|---|
| 1. Graphe | 105 livres, 441 citations étiquetées `CITER` |
| 2. PageRank | 1er : *1000 Years for Revenge* (12,46), 2e : *Losing Bin Laden* (8,77) |
| 3. Sous-graphe `neutral` | 13 livres, 9 citations |
| 4. Triangles | 560 au total ; maximum 76 (*A National Party No More*, *Bushwhacked*) |
| 5. Clusters | 1 cluster de 105 livres |

Le détail et l'explication de chaque résultat sont dans [comprendre.md](comprendre.md).

---

## 5. Sans IntelliJ : en ligne de commande

Depuis le dossier `spark_project2`, avec Maven installé (ou celui d'IntelliJ : `<IntelliJ>\plugins\maven\lib\maven3\bin\mvn`).

**PowerShell (Windows)**
```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-17"
$env:MAVEN_OPTS = "--add-exports java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
mvn compile exec:java "-Dexec.mainClass=org.example.Books"
```

**Bash (Linux, macOS, Git Bash)**
```bash
export MAVEN_OPTS="--add-exports java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
mvn compile exec:java -Dexec.mainClass=org.example.Books
```

Remplacer `Books` par `App` pour la partie 2. Un dossier contenant les CSV peut être passé en argument : `-Dexec.args="/chemin/vers/dossier"`.

---

## 6. Problèmes fréquents

| Message | Cause | Solution |
|---|---|---|
| `IllegalAccessError ... cannot access class sun.nio.ch.DirectBuffer` | options JVM absentes | ajouter les VM options (partie 4) ou `MAVEN_OPTS` (partie 5) |
| `WARN Shell - Did not find winutils.exe` | outil Hadoop pour Windows absent | **sans conséquence** ici (on ne fait que lire), à ignorer |
| `WARN FileSystem - Cleaner thread interrupted` + `InterruptedException` à la fin, avec `mvn exec:java` | Maven arrête un thread de Hadoop | sans conséquence, le programme est déjà terminé |
| `FileNotFoundException ... books_nodes.csv` | mauvais dossier de travail | Working directory = `spark_project2`, ou passer le dossier des CSV en argument |
| `NoSuchMethodError` / `ClassNotFoundException scala...` | version de Scala différente de `_2.13` | garder `scala.version` 2.13.x dans `pom.xml` |
| `NoClassDefFoundError: org/apache/spark/...` | `<scope>provided</scope>` sur Spark | retirer `provided` des dépendances Spark |
| `SLF4J: Defaulting to no-operation (NOP) logger`, plus aucun message de Spark | Maven retient `slf4j-api` 1.7.36 | déjà corrigé dans `pom.xml` (dépendance `slf4j-api` 2.0.7) |
| `maven-scala-plugin:2.15.0:compile ... ExecuteException: Process exited with an error: 1`, et plus haut `scala.reflect.internal.FatalError ... ClassfileParser` | Maven tourne avec un JDK trop récent (21, 25…) : Scala 2.13.8 ne sait pas lire ses classes | `File → Project Structure → Project → SDK = 17`, **et** `Settings → Build, Execution, Deployment → Build Tools → Maven → Runner → JRE = Use Project JDK` (ou 17), puis `Maven → Reload Project` |
| `Rule 0: requireJavaVersion failed` / « Ce projet doit etre compile avec le JDK 17 » | même cause, détectée par le `pom.xml` | même solution |
| `Unsupported class file major version` | Java trop récent | utiliser le JDK 17 |
| Code Scala en rouge dans l'éditeur | plugin ou SDK Scala manquant | installer le plugin Scala, puis `Maven → Reload Project` |
| Accents mal affichés (`Ar�tes`) dans un terminal Windows | encodage de la console | sans conséquence ; la console d'IntelliJ les affiche bien |
