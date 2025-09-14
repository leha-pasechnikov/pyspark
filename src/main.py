from pyspark.sql import SparkSession


def get_products_with_categories(products, categories, product_categories):
    """функция для создания датафрейма (продукт-категория) по левому соединению из 3 датафреймов (продукт, категория, связывающая таблица)"""
    return (products.
            join(product_categories, on="product_id", how="left")
            .join(categories, on="category_id", how="left")
            .select("product_name", "category_name")
            )


if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("pyspark_local") \
        .getOrCreate()

    products_csv = spark.read.option("header", "true").csv("data/products.csv", inferSchema=True)
    categories_csv = spark.read.option("header", "true").csv("data/category.csv", inferSchema=True)
    product_categories_csv = spark.read.option("header", "true").csv("data/product_categories.csv", inferSchema=True)

    result = get_products_with_categories(products_csv, categories_csv, product_categories_csv)
    result.show()

    spark.stop()
