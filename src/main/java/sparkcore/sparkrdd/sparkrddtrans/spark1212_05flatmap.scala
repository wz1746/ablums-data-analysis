package sparkcore.sparkrdd.sparkrddtrans

import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext, rdd}

object spark1212_05flatmap {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark框架
    val sparkConf = new SparkConf().setMaster("local").setAppName("wordCount")
    val sparkSession = new SparkContext(sparkConf)
    val flatValue : RDD[List[Int]]=sparkSession.makeRDD(List(List(1,2),List(3,4)))

    val resvalue=flatValue.flatMap(listElem=>{
      listElem
    })
    resvalue.collect().foreach(println)
    /////////////////////////////////
    val flatValuestr =sparkSession.makeRDD(List("helle spark "
      ,"hello scall"))
    val resvaluestr=flatValuestr.flatMap(listElemstr=>{
      listElemstr.split(" ")
    }
    )
    resvaluestr.collect().foreach(println)
    //////////////////////////////////////////////
    val flatvalue=sparkSession.makeRDD(List(List(1,2),3,"5",List(4,5)))
//    val resvalued:RDD[Int]=flatvalue.flatMap(listElem=>listElem)
val resvalued:RDD[Any]=flatvalue.flatMap { listElem => {
  listElem match {
    case list: List[Int] => list
    case dat:Int => List(dat)
    case datstr:String=>List(datstr)
  }
}
}
    resvalued.collect().foreach(println)
    // TODO 关闭连接,释放Spark框架环境
    sparkSession.stop()
  }
}
