package webteanslate

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, RowFactory, SparkSession}

object web {
  def main(args: Array[String]): Unit = {
    val arg = "datas/user_conversion.json"
    val sparkConf = new SparkConf().setMaster("local").setAppName("sparkweb")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()
    //读取文件
    val df: DataFrame = spark.read.json(arg)
    //创建数据表
    df.createOrReplaceTempView("user")
    df.show(10)
    val a="select pageid,count(*) as total from user group by pageid;"
    val totaldf=spark.sql(a)
    val totalrdd=totaldf.rdd
    val totalrdd2=totalrdd.map(mes=>{
      mes.getAs("pageid").toString
      mes.getAs("total")
    })
//    totaldf.show()
    val b="SELECT     userid,   pageid FROM user ORDER BY userid, actionTime;"
    val df1=spark.sql(b)
    df1.show(10)
    df1.createOrReplaceTempView("df1")
    val c="select userid,concat_ws(',',collect_list(pageid)) as col1 from df1 group by userid;"
    val df2=spark.sql(c)
    df2.show()
    val df2rdd=df2.rdd
    val flatrdd=df2rdd.flatMap( line => {
      // 将行转换为单词数组
      val sk=line.getAs[Any]("col1").toString
      val words: Array[String] = sk.split(",")
      // 将单个单词数组，转换为相邻单词数组
      for (i <- 0 until words.length - 1) yield words(i) + "-" + words(i+1)

    })
//    flatrdd.collect().foreach(println)
    val wordGroup = flatrdd.groupBy(word =>word)
    //4.对分组后的数据进行转换
    //(hello,hello,hello)(world,world)
    //(hello,3) ,(world,2)
    val  wordCount=wordGroup.map{
      case (word,list)=>{
        (word,list.size)
      }
    }
    //5.将转换结果财经到控制台打印出来
    //    (hello, 3), (world, 2)

    val fin=wordCount.map{
      case(word,cou)=>{
        (word,cou,word(0))
      }
    }

  fin.collect().foreach(println)
  val coltotal=totalrdd2.collect()

  }



}
