package project

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import scala.collection.immutable.ListMap

object SeventeenParser {

  val commaRegex = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)"
  val quotes = "\""
  val nullTokens = Set("", "None", "none", "null", "NULL", "NaN", "nan")
  val dateTimeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  /** (column index, card name) for every sparse card column of a group */
  type CardCols = List[(Int, String)]
  /** (index of user_n_games_bucket, index of user_game_win_rate_bucket) */
  type UserIdxs = (Int, Int)
  /** card name -> count (only counts > 0, in column order) */
  type CardCounts = Map[String, Int]

  /** (expansion, event_type, draft_id, draft_time, rank, event_match_wins, event_match_losses,
   *   pack_number, pick_number, pick, pick_maindeck_rate, pick_sideboard_in_rate,
   *   pack_card_*, pool_*, user_n_games_bucket, user_game_win_rate_bucket)
   */
  type DraftRow = (String, String, String, LocalDateTime, Option[String], Int, Int, Int, Int,
    String, Option[Double], Option[Double], CardCounts, CardCounts, Int, Option[Double])

  /** (expansion, event_type, draft_id, draft_time, game_time, build_index, match_number, game_number,
   *   rank, opp_rank, main_colors, splash_colors, on_play, num_mulligans, opp_num_mulligans,
   *   opp_colors, num_turns, won, zones, user_n_games_bucket, user_game_win_rate_bucket)
   *
   *  zones: "opening_hand" | "drawn" | "tutored" | "deck" | "sideboard" -> card counts
   */
  type GameRow = (String, String, String, LocalDateTime, LocalDateTime, Int, Int, Int,
    Option[String], Option[Double], Option[String], Option[String], Option[Boolean], Int, Int,
    Option[String], Int, Option[Boolean], Map[String, CardCounts], Int, Option[Double])

  // ---------------------------------------------------------------- helpers

  private def stripQuotes(value: String): String = {
    var v = value.trim
    if (v.startsWith(quotes)) v = v.substring(1)
    if (v.endsWith(quotes)) v = v.substring(0, v.length - 1)
    v
  }

  private def parseInt(value: String, default: Int = 0): Int = {
    val v = value.trim
    if (nullTokens.contains(v)) default
    else {
      try v.toInt
      catch { case _: NumberFormatException => v.toDouble.toInt }
    }
  }

  private def parseFloat(value: String): Option[Double] = {
    val v = value.trim
    if (nullTokens.contains(v)) None else Some(v.toDouble)
  }

  private def parseBool(value: String): Option[Boolean] = {
    value.trim match {
      case "True"  => Some(true)
      case "False" => Some(false)
      case _       => None
    }
  }

  private def parseOptString(value: String): Option[String] = {
    val v = value.trim
    if (nullTokens.contains(v)) None else Some(v)
  }

  /** Split keeping trailing empty fields (as Python's re.split does) */
  private def splitLine(line: String): Array[String] = line.split(commaRegex, -1)

  private def cardCounts(parts: Array[String], cols: CardCols): CardCounts = {
    // ListMap keeps the column order, like a Python dict
    ListMap(cols.flatMap { case (idx, card) =>
      val cnt = parseInt(parts(idx))
      if (cnt > 0) Some(card -> cnt) else None
    }: _*)
  }

  private def headersOf(headerLine: String): Array[String] =
    splitLine(headerLine).map(stripQuotes)

  private def userIdxsOf(headers: Array[String]): UserIdxs = {
    val nGames = headers.indexOf("user_n_games_bucket")
    val winRate = headers.indexOf("user_game_win_rate_bucket")
    require(nGames >= 0 && winRate >= 0, "user_* columns not found in header")
    (nGames, winRate)
  }

  /** Convert timestamp string (yyyy-MM-dd HH:mm:ss) to LocalDateTime */
  def parseDateTime(dt: String): LocalDateTime =
    LocalDateTime.parse(dt.trim, dateTimeFormat)

  // ---------------------------------------------------------------- schemas

  /** Function to extract the sparse column layout of the draft file from its header
   *
   *  @param headerLine first line of the draft csv
   *  @return pack_card_* columns, pool_* columns, indexes of the two user_* columns
   */
  def buildDraftSchema(headerLine: String): (CardCols, CardCols, UserIdxs) = {
    val headers = headersOf(headerLine)
    val packCols = headers.zipWithIndex.collect {
      case (h, i) if h.startsWith("pack_card_") => (i, h.substring("pack_card_".length))
    }.toList
    val poolCols = headers.zipWithIndex.collect {
      case (h, i) if h.startsWith("pool_") => (i, h.substring("pool_".length))
    }.toList
    (packCols, poolCols, userIdxsOf(headers))
  }

  /** Function to extract the sparse column layout of the game file from its header
   *
   *  @param headerLine first line of the game csv
   *  @return zone name -> columns of that zone, indexes of the two user_* columns
   */
  def buildGameSchema(headerLine: String): (Map[String, CardCols], UserIdxs) = {
    val headers = headersOf(headerLine)
    val prefixes = List("opening_hand_", "drawn_", "tutored_", "deck_", "sideboard_")
    val zoneCols = ListMap(prefixes.map { p =>
      p.dropRight(1) -> headers.zipWithIndex.collect {
        case (h, i) if h.startsWith(p) => (i, h.substring(p.length))
      }.toList
    }: _*)
    (zoneCols, userIdxsOf(headers))
  }

  // ---------------------------------------------------------------- parsers

  /** Function to parse draft records
   *
   *  @param line line that has to be parsed
   *  @return tuple containing the draft pick data, none in case of input errors (or header line)
   */
  def parseDraftLine(line: String,
                     packCols: CardCols = Nil,
                     poolCols: CardCols = Nil,
                     userIdxs: Option[UserIdxs] = None): Option[DraftRow] = {
    try {
      val parts = splitLine(line)
      if (parts(0).trim == "expansion") None
      else {
        val packCards = cardCounts(parts, packCols)
        val poolCards = cardCounts(parts, poolCols)

        val nGames = userIdxs.map(u => parseInt(parts(u._1))).getOrElse(0)
        val winRate = userIdxs.flatMap(u => parseFloat(parts(u._2)))

        Some((
          parts(0).trim,
          parts(1).trim,
          parts(2).trim,
          parseDateTime(parts(3)),
          parseOptString(parts(4)),
          parseInt(parts(5)),
          parseInt(parts(6)),
          parseInt(parts(7)),
          parseInt(parts(8)),
          stripQuotes(parts(9)),
          parseFloat(parts(10)),
          parseFloat(parts(11)),
          packCards,
          poolCards,
          nGames,
          winRate
        ))
      }
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse game records
   *
   *  @param line line that has to be parsed
   *  @return tuple containing the game data, none in case of input errors (or header line)
   */
  def parseGameLine(line: String,
                    zoneCols: Map[String, CardCols] = Map.empty,
                    userIdxs: Option[UserIdxs] = None): Option[GameRow] = {
    try {
      val parts = splitLine(line)
      if (parts(0).trim == "expansion") None
      else {
        val zones: Map[String, CardCounts] =
          ListMap(zoneCols.toList.map { case (zone, cols) => zone -> cardCounts(parts, cols) }: _*)

        val nGames = userIdxs.map(u => parseInt(parts(u._1))).getOrElse(0)
        val winRate = userIdxs.flatMap(u => parseFloat(parts(u._2)))

        Some((
          parts(0).trim,
          parts(1).trim,
          parts(2).trim,
          parseDateTime(parts(3)),
          parseDateTime(parts(4)),
          parseInt(parts(5)),
          parseInt(parts(6)),
          parseInt(parts(7)),
          parseOptString(parts(8)),
          parseFloat(parts(9)),
          parseOptString(parts(10)),
          parseOptString(parts(11)),
          parseBool(parts(12)),
          parseInt(parts(13)),
          parseInt(parts(14)),
          parseOptString(parts(15)),
          parseInt(parts(16)),
          parseBool(parts(17)),
          zones,
          nGames,
          winRate
        ))
      }
    } catch {
      case _: Exception => None
    }
  }

}