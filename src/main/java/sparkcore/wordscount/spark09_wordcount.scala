package sparkcore.wordscount

import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}

object spark09_wordcount {
  def main(args:Array[String]):Unit={
    //TODO 建立spark框架
    val sparkConf= new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    //1.读取文件，获取一行一行的数据
    // hello world
    val lines=sparkSession.textFile("E:\\sparkprject\\sparkcode\\datas\\wc.txt")
    //2.将一行数据进行拆分，形成一个一个的单词
    // "hello world" => hello, world, hello, world
    val  words=lines.flatMap(_.split(" "))
    //3.将数据根据单词进行分组，便于统计
    // (hello, hello, hello), (world, world)
    // val wordGroup = words.groupBy(word =>word)
    val wordone=words.map(word=>(word,1))
    //4.对分组后的数据进行转换
    //(hello,hello,hello)(world,world)
    //(hello,3) ,(world,2)
    val wordsum:RDD[(String,Int)]=wordone.reduceByKey(_+_)
    wordsum.collect().foreach(println)
//    val  wordTocount=wordGroup.map{
//      case (word,list)=>{
//        (word,list.size)
//      }
//    }
//    //5.将转换结果财经到控制台打印出来
//    //    (hello, 3), (world, 2)
//    val  array=wordTocount.collect()
//    array.foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }
}
