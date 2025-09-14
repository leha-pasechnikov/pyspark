import unittest
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from src.main import get_products_with_categories
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


class TestGetProductsWithCategories(unittest.TestCase):
    products_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True)
    ])
    categories_schema = StructType([
        StructField("category_id", IntegerType(), True),
        StructField("category_name", StringType(), True)
    ])
    pc_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("category_id", IntegerType(), True)
    ])
    result_schema = StructType([
        StructField("product_name", StringType(), True),
        StructField("category_name", StringType(), True)
    ])

    @classmethod
    def setUpClass(cls):
        """Создаём SparkSession один раз для всех тестов"""
        cls.spark = SparkSession.builder.appName("Тестирование PySpark").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        """Останавливаем SparkSession после всех тестов"""
        cls.spark.stop()

    def test_basic_case(self):
        """Базовый тест"""
        products = self.spark.createDataFrame([
            (1, "tovar1"),
            (2, "tovar2"),
            (3, "tovar3"),
            (4, "tovar4"),
            (5, "tovar5")
        ], self.products_schema)

        categories = self.spark.createDataFrame([
            (1, "category1"),
            (2, "category2"),
            (3, "category3"),
            (4, "category4")
        ], self.categories_schema)

        product_categories = self.spark.createDataFrame([
            (1, 1),
            (1, 4),
            (2, 1),
            (3, 2),
            (4, 3)
        ], self.pc_schema)

        result = get_products_with_categories(products, categories, product_categories)

        expected = self.spark.createDataFrame([
            ("tovar1", "category1"),
            ("tovar1", "category4"),
            ("tovar2", "category1"),
            ("tovar3", "category2"),
            ("tovar4", "category3"),
            ("tovar5", None)
        ], self.result_schema)

        assertDataFrameEqual(result, expected)



    def test_multiple(self):
        """тест на товары с несколькими категориями"""
        products = self.spark.createDataFrame([(1, "tovar1"), (2, "tovar2")], self.products_schema)
        categories = self.spark.createDataFrame([(1, "category1"),(2, "category2")], self.categories_schema)
        product_categories = self.spark.createDataFrame([(1,1),(1,2),(2,1)], self.pc_schema)

        result = get_products_with_categories(products, categories, product_categories)
        expected = self.spark.createDataFrame([("tovar1", "category1"),("tovar1", "category2"),("tovar2", "category1")], self.result_schema)
        assertDataFrameEqual(result, expected)

    def test_empty(self):
        """тест на пустые датафреймы"""
        products_empty = self.spark.createDataFrame([], self.products_schema)
        categories_empty = self.spark.createDataFrame([], self.categories_schema)
        product_categories_empty = self.spark.createDataFrame([], self.pc_schema)
        products = self.spark.createDataFrame([(1, "tovar1")], self.products_schema)
        categories = self.spark.createDataFrame([(1, "category1")], self.categories_schema)
        product_categories = self.spark.createDataFrame([(1, 1)], self.pc_schema)

        expected = self.spark.createDataFrame([], self.result_schema)
        result1 = get_products_with_categories(products_empty, categories_empty, product_categories_empty)
        assertDataFrameEqual(result1, expected)
        result2 = get_products_with_categories(products_empty, categories, product_categories)
        assertDataFrameEqual(result2, expected)
        result3 = get_products_with_categories(products_empty, categories_empty, product_categories)
        assertDataFrameEqual(result3, expected)
        result4 = get_products_with_categories(products_empty, categories, product_categories_empty)
        assertDataFrameEqual(result4, expected)

        expected = self.spark.createDataFrame([("tovar1", None)], self.result_schema)
        result1 = get_products_with_categories(products, categories, product_categories_empty)
        assertDataFrameEqual(result1, expected)
        result2 = get_products_with_categories(products, categories_empty, product_categories)
        assertDataFrameEqual(result2, expected)
        result3 = get_products_with_categories(products, categories_empty, product_categories_empty)
        assertDataFrameEqual(result3, expected)

        expected = self.spark.createDataFrame([("tovar1", "category1")], self.result_schema)
        result1 = get_products_with_categories(products, categories, product_categories)
        assertDataFrameEqual(result1, expected)

if __name__ == "__main__":
    unittest.main()
