from setuptools import setup, find_packages

setup(
    name="lakehouse-pipeline",
    version="1.0.0",
    author="Umesh Kuruva",
    author_email="uc.kuruva@gmail.com",
    description="NYC Taxi Medallion Lakehouse Pipeline — Bronze/Silver/Gold with Delta Lake",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    python_requires=">=3.9",
    install_requires=[
        "pyspark==3.4.1",
        "delta-spark==2.4.0",
    ],
    extras_require={
        "dev": ["pytest==7.4.0", "pytest-mock==3.11.1"],
        "airflow": ["apache-airflow==2.7.0"],
    },
)
