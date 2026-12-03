package project

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.SaveMode
import utils._

object SeventeenDraft {

    val path_to_datasets_big = "/datasets/big/"
    val path_to_datasets = "/datasets/"

    val path_draft_big = path_to_datasets_big + "draft_data_public.LTR.PremierDraft.csv"
    val path_game_big = path_to_datasets_big + "game_data_public.LTR.PremierDraft.csv"

    val path_draft = path_to_datasets + "draft_sample.csv"
    val path_game = path_to_datasets + "game_sample.csv"

    val path_output_naive = "/outputs/naive"
    val path_output_opt = "/outputs/opt"

    val basicLands = Set("Plains", "Island", "Swamp", "Mountain", "Forest")

    /** Python-like round(x, n) (round half to even on the exact value of the double) */
    def round(x: Double, digits: Int): Double =
        new java.math.BigDecimal(x).setScale(digits, java.math.RoundingMode.HALF_EVEN).doubleValue

    /** (card_name, (1, won)) for every card seen (opening hand or drawn) in the game */
    def extractGihGames(game: SeventeenParser.GameRow): Seq[(String, (Int, Int))] = {
        val won = if (game._18 == Some(true)) 1 else 0
        val zones = game._19
        val seenCards = zones.getOrElse("opening_hand", Map.empty[String, Int]).keySet ++
        zones.getOrElse("drawn", Map.empty[String, Int]).keySet
        seenCards.toSeq.map(cardName => (cardName, (1, won)))
    }

    def bucketPickTier(ata: Double): String = {
        if (ata <= 4.0) "early_picks"
        else if (ata <= 9.0) "mid_picks"
        else "late_picks"
    }

    def main(args: Array[String]): Unit = {
        // Create a SparkConf object; the configuration settings you put here will override those given in the spark-submit
        val sparkConf = new SparkConf()
        .setAppName("SeventeenDraft job")
        val spark = SparkSession.builder.config(sparkConf).getOrCreate()
        val sc = spark.sparkContext

        val sqlContext = spark.sqlContext // needed to save as CSV
        import sqlContext.implicits._

        if (args.length < 2) {
            println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
            println("The second parameter should indicate the job: "
                + "naive for the naive approach, "
                + "opt for the optimized approach (broadcast of game_gihwr)")
            return
        }

        val deploymentMode = args(0)
        Commons.initializeSparkContext(deploymentMode, sc)
        var writeMode = deploymentMode
        if(deploymentMode == "sharedRemote"){
            writeMode = "remote"
        }
        val job = args(1)

        // Initialize input
        val rawGame = sc.textFile(Commons.getDatasetPath(deploymentMode, path_game_big))
        val (zoneCols, gameUserIdxs) = SeventeenParser.buildGameSchema(rawGame.first())

        val rddGame = rawGame.
        flatMap(line => SeventeenParser.parseGameLine(line, zoneCols, Some(gameUserIdxs)))

        val rawDraft = sc.textFile(Commons.getDatasetPath(deploymentMode, path_draft_big))
        val (packCols, poolCols, draftUserIdxs) = SeventeenParser.buildDraftSchema(rawDraft.first())

        val rddDraft = rawDraft.
        flatMap(line => SeventeenParser.parseDraftLine(line, packCols, poolCols, Some(draftUserIdxs)))

        if (job == "naive") {
            // (card_name, (ata, pick_count))
            val draftAta = rddDraft.
                map(x => (x._10, (x._9 + 1, 1))).
                reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (v._1.toDouble / v._2, v._2))

            // (card_name, (gih_win_rate, gih_game_count))
            val gameGihwr = rddGame.
                flatMap(extractGihGames).
                filter(x => !basicLands.contains(x._1)).
                reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (v._2.toDouble / v._1, v._1))

            // (card_name, ata, pick_count, gih_win_rate, gih_game_count)
            val joinedCards = draftAta.
                join(gameGihwr).
                map(kv => (
                kv._1,
                round(kv._2._1._1, 2),
                kv._2._1._2,
                round(kv._2._2._1, 4),
                kv._2._2._2
                ))

            /*joinedCards.
                coalesce(1).
                toDF().write.format("csv").mode(SaveMode.Overwrite).
                save(Commons.getDatasetPath(writeMode,path_output_naive))
            */
            val tierGihwr = joinedCards.
                map(x => (bucketPickTier(x._2), (x._4, 1))).
                reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (round(v._1 / v._2, 4), v._2))

            println(tierGihwr.collect().toList)
        }
        else if (job == "opt") {
            import org.apache.spark.HashPartitioner
            val partitioner = new HashPartitioner(8)
            // (card_name, (ata, pick_count))
            val optDraftAta = rddDraft.
                map(x => (x._10, (x._9 + 1, 1))).
                reduceByKey(partitioner, (a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (v._1.toDouble / v._2, v._2))

            // (card_name, (gih_win_rate, gih_game_count))
            val optGameGihwr = rddGame.
                flatMap(extractGihGames).
                filter(x => !basicLands.contains(x._1)).
                reduceByKey(partitioner, (a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (v._2.toDouble / v._1, v._1))

            val brGameGihwr = sc.broadcast(optGameGihwr.collectAsMap())

            val optJoinedCards = optDraftAta.flatMap(kv =>
                if (brGameGihwr.value.contains(kv._1)) {
                val g = brGameGihwr.value(kv._1)
                Seq((
                    kv._1,
                    round(kv._2._1, 2),
                    kv._2._2,
                    round(g._1, 4),
                    g._2
                ))
                } else Seq.empty
            )
            /*
            optJoinedCards.
                coalesce(1).
                toDF().write.format("csv").mode(SaveMode.Overwrite).
                save(Commons.getDatasetPath(writeMode,path_output_opt))
            */
            val optTierGihwr = optJoinedCards.
                map(x => (bucketPickTier(x._2), (x._4, 1))).
                reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2)).
                mapValues(v => (round(v._1 / v._2, 4), v._2))

            println(optTierGihwr.collect().toList)
        }
        else {
            println("Wrong job name")
        }

    }

}