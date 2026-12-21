package webteanslate;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class hive {
    public static void main(String[] args) {
        // 创建SparkSession，并启用Hive支持
        SparkSession spark = SparkSession.builder()
                .appName("Spark Hive Example")
                .config("spark.sql.warehouse.dir", "/user/hive/warehouse")
                .enableHiveSupport()
                .getOrCreate();

        // 显示SparkSession中的所有配置
        System.out.println(spark.conf().getAll());

        // 创建Hive数据库
        spark.sql("CREATE DATABASE IF NOT EXISTS example_db");

        // 使用创建的数据库
        spark.sql("USE example_db");

        // 创建Hive表
        spark.sql("CREATE TABLE IF NOT EXISTS example_table (id INT, name STRING)");

        // 加载数据到Hive表
        spark.sql("INSERT INTO example_table VALUES (1, 'Alice'), (2, 'Bob')");

        // 查询Hive表中的数据
        Dataset<Row> df = spark.sql("SELECT * FROM example_table");
        df.show();

        // 关闭SparkSession
        spark.stop();
    }
}
