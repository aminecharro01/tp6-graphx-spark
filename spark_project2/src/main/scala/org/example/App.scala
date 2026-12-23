package org.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkContext
import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexRDD, GraphLoader}
import org.apache.spark.rdd.RDD

// Partie 2 du TP : premier graphe de propriétés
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

    // Quelques exemples du cours
    println("Arêtes où src > dst : " + graph.edges.filter(e => e.srcId > e.dstId).count())
    graph.triplets.map(t => t.srcAttr._1 + " est le " + t.attr + " de " + t.dstAttr._1).collect().foreach(println)
    graph.inDegrees.collect().foreach { case (id, d) => println("Degré entrant de " + id + " : " + d) }

    spark.stop()
  }
}
