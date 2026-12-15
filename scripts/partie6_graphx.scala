// =============================================================================
// partie6_graphx.scala - Partie 6 (Scala) : GraphX sur le graphe stations -> trajets
//
// Entrées (exportées par partie6_graphframes.py, mêmes données que GraphFrames) :
//   s3a://lake/gold/graph_analysis/graphx_input/vertices   (vid: Long, id, city, zone_type, capacity...)
//   s3a://lake/gold/graph_analysis/graphx_input/edges      (src_vid, dst_vid, period) : 1 arête par trajet
//   s3a://lake/gold/graph_analysis/graphx_input/pagerank_graphframes (pour la comparaison)
// Sorties :
//   s3a://lake/gold/graph_analysis/type_resultat=graphx_metriques/city=.../  (Parquet)
//   rapport/mesures/partie6_graphx.json
//
// Lancement : scripts/partie6_graphx.sh (spark-shell, Scala 2.12, Spark 3.5.6)
// =============================================================================
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import spark.implicits._

val base = "s3a://lake/gold/graph_analysis"
def chrono[T](label: String)(f: => T): (T, Double) = {
  val t0 = System.nanoTime; val r = f; val s = (System.nanoTime - t0) / 1e9
  println(f"[temps] $label%-40s $s%7.3f s"); (r, s)
}

// -----------------------------------------------------------------------------
// 1. Construction du graphe : VertexId numérique (Long) unique par station
// -----------------------------------------------------------------------------
case class Station(id: String, city: String, zoneType: String, capacity: Int)

val vdf = spark.read.parquet(s"$base/graphx_input/vertices")
val edf = spark.read.parquet(s"$base/graphx_input/edges")

val verticesRDD: RDD[(VertexId, Station)] = vdf
  .select("vid", "id", "city", "zone_type", "capacity").as[(Long, String, String, String, Int)].rdd
  .map { case (vid, id, city, zt, cap) => (vid, Station(id, city, zt, cap)) }
// Attribut d'arête = période du trajet ; multigraphe : 1 arête par trajet => pondération
val edgesRDD: RDD[Edge[String]] = edf
  .select("src_vid", "dst_vid", "period").as[(Long, Long, String)].rdd
  .map { case (s, d, p) => Edge(s, d, p) }

val (graph, tConstr) = chrono("construction du Graph") {
  val g = Graph(verticesRDD, edgesRDD).cache(); g.vertices.count(); g.edges.count(); g
}
println(s"Sommets : ${graph.numVertices} | arêtes (trajets) : ${graph.numEdges}")

// -----------------------------------------------------------------------------
// 2. Degrés
// -----------------------------------------------------------------------------
val (degres, tDeg) = chrono("degrés (in/out)") {
  graph.inDegrees.fullOuterJoin(graph.outDegrees)
    .mapValues { case (i, o) => (i.getOrElse(0), o.getOrElse(0)) }.cache()
}
degres.count()

// -----------------------------------------------------------------------------
// 3. PageRank statique : 20 itérations, probabilité de saut 0,15 (comme GraphFrames)
// -----------------------------------------------------------------------------
val (pr, tPr) = chrono("PageRank GraphX (20 itérations)") {
  val p = graph.staticPageRank(20, 0.15).vertices.cache(); p.count(); p
}

// -----------------------------------------------------------------------------
// 4. Composantes connexes : sous-réseaux isolés (attendu : une par ville)
// -----------------------------------------------------------------------------
val (cc, tCc) = chrono("connectedComponents") {
  val c = graph.connectedComponents().vertices.cache(); c.count(); c
}
val composantes = cc.join(verticesRDD).map { case (_, (comp, st)) => (comp, st.city) }
  .distinct().groupByKey().collect()
println(s"Composantes connexes : ${composantes.length}")
composantes.foreach { case (comp, villes) => println(s"  composante $comp -> ${villes.mkString(", ")}") }

// -----------------------------------------------------------------------------
// 5. Plus courts chemins (en nombre de trajets/sauts) vers la gare principale de
//    chaque ville = gare de plus grande capacité
// -----------------------------------------------------------------------------
val gares = vdf.filter($"zone_type" === "gare")
  .withColumn("r", row_number().over(Window.partitionBy("city").orderBy(desc("capacity"), asc("id"))))
  .filter($"r" === 1).select("vid", "id", "city").as[(Long, String, String)].collect()
println("Stations de référence : " + gares.map { case (_, id, c) => s"$id ($c)" }.mkString(", "))
val (sp, tSp) = chrono("ShortestPaths vers les gares") {
  val s = ShortestPaths.run(graph, gares.map(_._1).toSeq).vertices.cache(); s.count(); s
}
val gareDeVille = gares.map { case (vid, _, c) => c -> vid }.toMap

// -----------------------------------------------------------------------------
// 6. Table de résultats GraphX -> Gold (partitionnée par ville)
// -----------------------------------------------------------------------------
val resultats = verticesRDD.join(pr).join(degres).join(cc).join(sp).map {
  case (vid, ((((st, rank), (din, dout)), comp), dist)) =>
    (st.id, st.city, st.zoneType, st.capacity, rank, din, dout, comp,
     dist.get(gareDeVille(st.city)).map(_.toInt).getOrElse(-1))
}.toDF("id", "city", "zone_type", "capacity", "pagerank_graphx", "in_degree", "out_degree",
       "composante", "sauts_vers_gare_principale").cache()

resultats.orderBy(desc("pagerank_graphx")).show(10, false)
resultats.write.mode("overwrite").partitionBy("city").parquet(s"$base/type_resultat=graphx_metriques")

println("Distribution des distances (sauts) vers la gare principale de la ville :")
resultats.groupBy("city", "sauts_vers_gare_principale").count().orderBy("city", "sauts_vers_gare_principale").show(30, false)

// -----------------------------------------------------------------------------
// 7. Comparaison avec GraphFrames sur un même sous-graphe (Marrakech)
// -----------------------------------------------------------------------------
val gf = spark.read.parquet(s"$base/graphx_input/pagerank_graphframes")
  .select($"id", $"pagerank".as("pagerank_gf"), $"inDegree".as("in_gf"), $"outDegree".as("out_gf"))
val cmp = resultats.join(gf, "id")
  .withColumn("ecart_pr", abs($"pagerank_graphx" - $"pagerank_gf"))
  .withColumn("ecart_deg", (abs($"in_degree" - $"in_gf") + abs($"out_degree" - $"out_gf")).cast("long"))
val marrakech = cmp.filter($"city" === "Marrakech")
val stats = cmp.agg(max("ecart_pr").as("ecart_pr_max"), max("ecart_deg").as("ecart_degres_max"),
                    sum("pagerank_graphx").as("somme_pr_graphx"), sum("pagerank_gf").as("somme_pr_gf")).first()
val topGx = marrakech.orderBy(desc("pagerank_graphx")).limit(10).select("id").as[String].collect()
val topGf = marrakech.orderBy(desc("pagerank_gf")).limit(10).select("id").as[String].collect()
println(f"Écart max de PageRank (GraphX vs GraphFrames, après arrondi à 1e-4) : ${stats.getDouble(0)}%.4f")
println(s"Écart max de degrés : ${stats.getLong(1)}")
println(f"Somme des PageRank : GraphX ${stats.getDouble(2)}%.1f | GraphFrames ${stats.getDouble(3)}%.1f (400 sommets)")
println("Top 10 Marrakech GraphX      : " + topGx.mkString(", "))
println("Top 10 Marrakech GraphFrames : " + topGf.mkString(", "))
println(s"Classements identiques : ${topGx.sameElements(topGf)}")
marrakech.orderBy(desc("pagerank_graphx")).select("id", "zone_type", "pagerank_graphx", "pagerank_gf", "in_degree", "in_gf").show(10, false)

// -----------------------------------------------------------------------------
// 8. Mesures pour le rapport
// -----------------------------------------------------------------------------
val json =
  s"""{
     |  "temps_s": {"construction": $tConstr, "degres": $tDeg, "pagerank_20_iter": $tPr,
     |              "connected_components": $tCc, "shortest_paths": $tSp},
     |  "nb_sommets": ${graph.numVertices}, "nb_aretes": ${graph.numEdges},
     |  "nb_composantes": ${composantes.length},
     |  "stations_reference": [${gares.map { case (_, id, c) => s""""$id ($c)"""" }.mkString(", ")}],
     |  "ecart_pagerank_max": ${stats.getDouble(0)}, "ecart_degres_max": ${stats.getLong(1)},
     |  "somme_pr_graphx": ${stats.getDouble(2)}, "somme_pr_graphframes": ${stats.getDouble(3)},
     |  "top10_marrakech_graphx": [${topGx.map("\"" + _ + "\"").mkString(", ")}],
     |  "top10_marrakech_graphframes": [${topGf.map("\"" + _ + "\"").mkString(", ")}],
     |  "classements_identiques": ${topGx.sameElements(topGf)}
     |}""".stripMargin
val out = new java.io.PrintWriter("/home/jovyan/work/rapport/mesures/partie6_graphx.json", "UTF-8")
out.write(json); out.close()
println("Mesures enregistrées dans rapport/mesures/partie6_graphx.json")
System.exit(0)
