# TP6 : GraphX

**École Marocaine des Sciences de l'Ingénieur (EMSI)**  
**Module :** Écosystème Big Data 2  
**Enseignante :** Pr. Samiya Qanoune  

---

## Objectifs du TP
- Créer un projet Scala avec Maven dans IntelliJ IDEA
- Configurer le `pom.xml` pour Spark 3.5.0 et Scala 2.13
- Configurer l'exécution : options de la JVM et messages de Spark
- Créer un premier graphe de propriétés avec GraphX
- Exercice : PageRank, sous-graphe, triangles et composantes connexes

---

## 1. Projet Spark sous IntelliJ

### 1/6 — Créer le projet Maven
Démarrer IntelliJ IDEA, fermer tous les projets ouverts et ajouter le plugin Scala :  
`Écran d'accueil → Plugins → Rechercher « scala » → Scala (JetBrains) → Install`. IntelliJ sera redémarré.

Créer un nouveau projet : `Projects → New Project`, avec les réglages suivants :

| Champ | Valeur |
| :--- | :--- |
| **Generators** | Maven Archetype |
| **Name** | `spark_project2` |
| **Location** | `C:\TP\GraphX` |
| **JDK** | 17 Oracle OpenJDK 17.0.8 |
| **Catalog** | Maven Central |
| **Archetype** | `org.scala-tools.archetypes:scala-archetype-simple` |

*Un archétype est un modèle de projet Maven : celui-ci génère un projet Scala, à adapter ensuite à Spark.*

Cliquer sur **Create**.

### 2/6 — Modifier le `pom.xml`
Ouvrir le fichier `pom.xml` et modifier la version de Scala : pour Spark 3.5.0, c'est la `2.13.8` :
```xml
<scala.version>2.13.8</scala.version>
```

Supprimer la dépendance `junit` :
```xml
<dependency>
    <groupId>junit</groupId>
    ...
</dependency>
```

Supprimer aussi les lignes suivantes (anciens réglages de tests et de compilation) :
```xml
<testSourceDirectory>src/test/scala</testSourceDirectory>
<dependency>
    <groupId>org.scala-tools.testing</groupId>
    <artifactId>specs_${scala.version}</artifactId>
    <version>1.6.5</version>
    <scope>test</scope>
</dependency>
<configuration>
    <args>
        <arg>-make:transitive</arg>
        <arg>-dependencyfile</arg>
        <arg>${project.build.directory}/.scala_dependencies</arg>
    </args>
</configuration>
```

### 3/6 — Ajouter les dépendances Spark
Supprimer le dossier `test` : `clic droit > Delete`.

Ajouter les dépendances suivantes, depuis `https://mvnrepository.com/artifact/org.apache.spark`, entre `<dependencies>` et `</dependencies>` :
```xml
<dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-core_2.13</artifactId>
    <version>3.5.0</version>
</dependency>
<dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-sql_2.13</artifactId>
    <version>3.5.0</version>
</dependency>
<dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-graphx_2.13</artifactId>
    <version>3.5.0</version>
</dependency>
```

> **N.B :** supprimer la ligne `<scope>provided</scope>` des dépendances copiées depuis le site.  
> Inutile d'ajouter `log4j-core` : `spark-core` apporte déjà Log4j 2 (version 2.20.0).

### 4/6 — Configurer l'exécution
Ouvrir le fichier `src/main/scala/org/example/App.scala` (dossier affiché `org.example` dans IntelliJ).  
Supprimer la fonction `foo` et son appel dans `main()` :
```scala
def foo(x : Array[String]) = x.foldLeft("")((a,b) => a + b)
```

Depuis le menu `Run > Edit Configurations → Add New... (+) → Application` :

| Champ | Valeur |
| :--- | :--- |
| **Name** | `App` |
| **Run on** | Local machine |
| **Build and run** | Java 17 — SDK du module `spark_project2` |
| **Classe principale** | `org.example.App` |

*`org.example.App` est l'objet qui contient la méthode `main`.*

### 5/6 — Ajouter les options de la JVM
Cliquer sur `Modify options → Add VM options`.

Dans le champ qui apparaît, ajouter les options suivantes, sur une seule ligne, séparées par des espaces :
```text
--add-exports java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
```

**Pourquoi ces options ?** Depuis Java 17, les paquets internes du JDK sont fermés. Sans ces options, Spark s'arrête (`IllegalAccessError`). `spark-submit` les ajoute tout seul ; IntelliJ, non.

Valider les modifications avec **OK**.

### 6/6 — Configurer les messages de Spark
Créer le dossier `src/main/resources` (`clic droit sur main > New > Directory`).  
Créer le fichier `src/main/resources/log4j2.properties` :
```properties
rootLogger.level = warn
rootLogger.appenderRef.stdout.ref = console
appender.console.type = Console
appender.console.name = console
appender.console.target = SYSTEM_OUT
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{HH:mm:ss} %-5p %c{1}:%L - %m%n
```

> **Syntaxe Log4j 2 :** Les lignes `log4j.appender...` ou `log4j.rootLogger...` sont l'ancienne syntaxe Log4j 1 : Log4j 2 les ignore, et Spark n'affiche plus rien, même ses erreurs.  
> **Variante :** `sc.setLogLevel("WARN")` dans le code, juste après la création de `sc`.  
> **Résultat :** seuls les avertissements (`WARN`) et les erreurs de Spark s'affichent dans la console.

---

## 2. Premier graphe

Modifier le fichier `App.scala` comme suit :
```scala
package org.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkContext
import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexRDD, GraphLoader}
import org.apache.spark.rdd.RDD

object App {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local").appName("Exemple Spark GraphX")
      .getOrCreate()
    val sc = spark.sparkContext
    type VertexId = Long

    // Créer un RDD pour les sommets et un pour les arêtes
    val users: RDD[(VertexId, (String, String))] = sc.parallelize(Seq(
      (3L, ("rxin", "student")),
      (7L, ("jgonzal", "postdoc")),
      (5L, ("franklin", "prof")),
      (2L, ("istoica", "prof"))
    ))
    val edges: RDD[Edge[String]] = sc.parallelize(Seq(
      Edge(3L, 7L, "collab"),
      Edge(5L, 3L, "advisor"),
      Edge(2L, 5L, "colleague"),
      Edge(5L, 7L, "PI")
    ))

    // Créer le graphe
    val graph = Graph(users, edges)

    // Afficher les sommets et les arêtes
    graph.vertices.foreach(println)
    graph.edges.foreach(println)

    // Compter les utilisateurs ayant la fonction "postdoc"
    println(graph.vertices.filter { case (id, (name, pos)) => pos == "postdoc" }.count())
  }
}
```

Lancer l'exécution du programme (`▶` ou `Maj + F10`) :
```text
(3,(rxin,student))
(7,(jgonzal,postdoc))
(5,(franklin,prof))
(2,(istoica,prof))
Edge(3,7,collab)
Edge(5,3,advisor)
Edge(2,5,colleague)
Edge(5,7,PI)
1
```

Tester quelques exemples du cours.

---

## 3. Exercice — Graphe de citations entre livres

Le fichier `books_edges.csv` contient deux colonnes séparées par un espace : les `id` de deux livres, le premier citant le second dans sa bibliographie.  
Le fichier `books_node.csv` contient trois colonnes séparées par un point-virgule : l'`id` d'un livre, son `titre` et son `idéologie`.

**Travail demandé :**
1. Utiliser ces deux fichiers pour créer un graphe : chaque nœud contient `(id, titre, idéologie)` et les relations sont étiquetées par `"CITER"`.
2. Calculer le **PageRank** de chaque livre : afficher l'`id`, le `titre` et le `PageRank`.
3. Créer un **sous-graphe** des livres dont l'idéologie est `"neutral"`.
4. Calculer le nombre de **triangles** (`triangleCount`) de chaque livre.
5. Combien de **clusters** forment les livres ?

### Méthodes GraphX utiles

| Méthode | Résultat |
| :--- | :--- |
| `pageRank(0.0001)` | rang de chaque livre |
| `subgraph(vpred = ...)` | sous-graphe |
| `triangleCount()` | triangles par livre |
| `connectedComponents()` | composantes connexes |