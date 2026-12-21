package sparkSQL

import org.apache.spark.SparkConf
import org.apache.spark.sql.{Dataset, SparkSession}

object spark11_ds {
  def main(args: Array[String]): Unit = {
    //TODO 建立spark-sql框架环境
    val sparkConf =new SparkConf().setMaster("local").setAppName("sparksql")
    val sparksession: SparkSession=SparkSession.builder.config(sparkConf).getOrCreate()
    import  sparksession.implicits._
    //dataset：数据API：对象与数据框的转换工具
    //1.强类型：编译检查，避免运行错误
    //2.优化执行：封装了RDD算子的操作集
    //3.多种操作：既包含函数式，有包含sql查询
    //4.互相转换，可以和rdd。dataframe互相转换
    val seq=Seq(1,2,3,4)
    val devalue :Dataset[Int]=seq.toDS()
    devalue.show()
    sparksession.close()
  }
}
