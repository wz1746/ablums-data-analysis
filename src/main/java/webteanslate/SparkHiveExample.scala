//package cn.itcast.conversion
//
//
//import org.apache.spark.api.java.JavaRDD
//import org.apache.spark.api.java.function.FlatMapFunction
//import org.apache.spark.api.java.function.ForeachFunction
//import org.apache.spark.sql._
//import org.apache.spark.sql.types.DataTypes
//import org.apache.spark.sql.types.StructField
//import org.apache.spark.sql.types.StructType
//
//import java.io.IOException
//import java.util
//import java.util.{ArrayList, Iterator, List}
//
//
//object PageConversion {
//  def main(arg: Array[String]): Unit = {
//    val spark = SparkSession.builder.appName("page_conversion").getOrCreate
//    val userConversionDS = spark.read.json(arg(0))
//    userConversionDS.createOrReplaceTempView("conversion_table")
//    val pageIdPvDS = spark.sql("select pageid,count(*) as pageid_count " + "from conversion_table " + "group by pageid")
//    val useridGroupSortDS = spark.sql("select userid,actionTime,pageid " + "from conversion_table " + "order by userid,actionTime")
//    useridGroupSortDS.createOrReplaceTempView("conversion_group_sort_table")
//    val pageConversionRDD = spark.sql("select userid," + "concat_ws(',',collect_list(pageid)) as column2s " + "from conversion_group_sort_table " + "group by userid").toJavaRDD
//    val rowRDD = pageConversionRDD.flatMap(new FlatMapFunction[Row, Row]() {
//      @throws[Exception]
//      override def call(row: Row): util.Iterator[Row] = {
//        val list = new util.ArrayList[Row]
//        val page = row.get(1).toString.split(",")
//        var pageConversionStr = ""
//        for (i <- 0 until page.length - 1) {
//          if (!(page(i) == page(i + 1))) {
//            pageConversionStr = page(i) + "_" + page(i + 1)
//            list.add(RowFactory.create(pageConversionStr))
//          }
//        }
//        list.iterator
//      }
//    })
//    val schema = DataTypes.createStructType(Array[StructField](DataTypes.createStructField("page_conversion", DataTypes.StringType, true)))
//    spark.createDataFrame(rowRDD, schema).registerTempTable("page_conversion_table")
//    spark.sql("select page_conversion," + "count(*) as page_conversion_count " + "from page_conversion_table " + "group by page_conversion").createOrReplaceTempView("page_conversion_count_table")
//    val pageConversionCountDS = spark.sql("select page_conversion_count," + "split(page_conversion,'_')[0] as start_page," + "split(page_conversion,'_')[1] as last_page " + "from page_conversion_count_table")
//    pageConversionCountDS.join(pageIdPvDS, new Column("start_page").equalTo(new Column("pageid")), "left").createOrReplaceTempView("page_conversion_join")
//    val resultDS = spark.sql("select " + "concat(pageid,'_',last_page) as conversion," + "round(" + "CAST(page_conversion_count AS DOUBLE)/CAST(pageid_count AS DOUBLE)" + ",3) as rage " + "from page_conversion_join")
////    try conversionToHBase(resultDS)
//    catch {
//      case e: IOException =>
//        e.printStackTrace()
//    }
////    HbaseConnect.closeConnection()
////    spark.close()
////  }
////
////  @throws[IOException]
////  def conversionToHBase(dataset: Dataset[Row]): Unit = {
////    HbaseUtils.createTable("conversion", "page_conversion")
////    val column = Array("convert_page", "convert_rage")
////    dataset.foreach(new ForeachFunction[Row]() {
////      @throws[Exception]
////      override def call(row: Row): Unit = {
////        val conversion = row.get(0).toString
////        val rage = row.get(1).toString
////        val value = Array(conversion, rage)
////        HbaseUtils.putsToHBase("conversion", conversion + rage, "page_conversion", column, value)
////      }
////    })
//  }
//}
