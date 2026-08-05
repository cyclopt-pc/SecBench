from setuptools import setup, find_packages

setup(
    name="secbench",
    version="1.0.0",
    description="A secure benchmarker tool for comprehensive high-frequency system monitoring and safe script execution",
    author="Eleftherios",
    packages=find_packages(),
    install_requires=[
        "numpy",
        "psutil",
        "matplotlib",
        "python-dotenv",
        "pika",
        "docker",
        "jinja2",
        "nvidia-ml-py"
    ],
    python_requires=">=3.8",
)
