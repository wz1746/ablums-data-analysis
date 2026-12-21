package Categoty_Top

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}

object CategoryTop3 { def main(args: Array[String]): Unit = {
  //todo
  val arg = args(0)
  val sparkConf = new SparkConf().setMaster("yarn").setAppName("sparkSQL")
  val spark = SparkSession.builder().config(sparkConf).getOrCreate()
  //读取文件
  val df: DataFrame = spark.read.json(arg)
  //创建数据表
  //创建数据表
  df.createOrReplaceTempView("user")
  //
  val a = "with tmp2  (with tmp (select address_name,product_id,"+
    "SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) as view_value," +
    "SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) as purchase_value ," +
    "SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) as cart_value "+
    "from user group by address_name,product_id ) "+
  " select address_name,product_id,view_value,purchase_value,cart_value,row_number() over (partition by address_name order by view_value DESC) as rank from tmp) "

  val b=" select  address_name,product_id,view_value,purchase_value,cart_value from tmp2 where rank <=3 order by address_name ASC"


  spark.sql(a+b).show(10000)

  spark.close()

}}
