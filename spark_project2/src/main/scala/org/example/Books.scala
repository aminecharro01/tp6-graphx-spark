package org.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.rdd.RDD

// Partie 3 du TP : graphe de citations entre livres
object Books {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local").appName("TP6 GraphX - Livres").getOrCreate()
    val sc = spark.sparkContext

    // Les fichiers sont dans le dossier tp6, à côté du projet
    val dossier = if (args.nonEmpty) args(0) else ".."

    // 1. Création du graphe ---------------------------------------------------
    // books_nodes.csv : id;titre;idéologie
    // trim enlève le "\r" des fins de ligne Windows, sinon "neutral\r" != "neutral"
    val livres: RDD[(VertexId, (String, String))] = sc.textFile(dossier + "/books_nodes.csv")
      .map(_.trim).filter(_.nonEmpty)
      .map { ligne =>
        val c = ligne.split(";")
        (c(0).trim.toLong, (c(1).trim, c(2).trim))
      }

    // books_edges.csv : idCitant idCité (séparés par un espace)
    val citations: RDD[Edge[String]] = sc.textFile(dossier + "/books_edges.csv")
      .map(_.trim).filter(_.nonEmpty)
      .map { ligne =>
        val c = ligne.split("\\s+")
        Edge(c(0).toLong, c(1).toLong, "CITER")
      }

    val graphe: Graph[(String, String), String] = Graph(livres, citations)

    println("=== 1. Graphe ===")
    println("Nombre de livres : " + graphe.numVertices)
    println("Nombre de citations : " + graphe.numEdges)
    graphe.triplets.take(5).foreach { t =>
      println(t.srcAttr._1 + " --CITER--> " + t.dstAttr._1)
    }

    // 2. PageRank -------------------------------------------------------------
    // pageRank(tol) : on itère jusqu'à ce que les rangs varient de moins de 0.0001
    val rangs = graphe.pageRank(0.0001).vertices
    val rangsAvecTitre = graphe.vertices.join(rangs)
      .map { case (id, ((titre, _), rang)) => (id, titre, rang) }
      .sortBy(_._3, ascending = false)

    println("\n=== 2. PageRank (10 premiers) ===")
    rangsAvecTitre.take(10).foreach { case (id, titre, rang) =>
      println(f"$id%4d  $rang%7.4f  $titre")
    }

    // 3. Sous-graphe des livres "neutral" -------------------------------------
    // vpred garde les sommets voulus ; les arêtes dont un bout disparaît sont retirées
    val neutres = graphe.subgraph(vpred = (id, attr) => attr._2 == "neutral")

    println("\n=== 3. Sous-graphe neutral ===")
    println("Livres : " + neutres.numVertices + ", citations : " + neutres.numEdges)
    neutres.vertices.collect().sortBy(_._1).foreach { case (id, (titre, _)) =>
      println(f"$id%4d  $titre")
    }
    neutres.triplets.collect().foreach { t =>
      println("  " + t.srcAttr._1 + " --CITER--> " + t.dstAttr._1)
    }

    // 4. Triangles ------------------------------------------------------------
    // Nombre de triangles (A-B, B-C, C-A) auxquels chaque livre participe
    val triangles = graphe.triangleCount().vertices
    val trianglesAvecTitre = graphe.vertices.join(triangles)
      .map { case (id, ((titre, _), nb)) => (id, titre, nb) }
      .sortBy(t => (-t._3, t._1))

    println("\n=== 4. Triangles (10 premiers) ===")
    trianglesAvecTitre.take(10).foreach { case (id, titre, nb) =>
      println(f"$id%4d  $nb%3d  $titre")
    }
    println("Nombre total de triangles : " + triangles.map(_._2).sum().toLong / 3)

    // 5. Clusters (composantes connexes) --------------------------------------
    // Chaque livre reçoit l'id le plus petit de sa composante
    val composantes = graphe.connectedComponents().vertices
    val nbClusters = composantes.map(_._2).distinct().count()

    println("\n=== 5. Clusters ===")
    println("Nombre de clusters : " + nbClusters)
    composantes.map { case (_, cluster) => (cluster, 1) }.reduceByKey(_ + _)
      .collect().sortBy(_._1).foreach { case (cluster, taille) =>
        println("Cluster " + cluster + " : " + taille + " livres")
      }

    spark.stop()
  }
}
