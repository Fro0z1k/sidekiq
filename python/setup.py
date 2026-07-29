from setuptools import setup, find_packages

setup(
    name="sidekiq",
    version="0.1.0",
    description="Python port of Sidekiq — Redis-backed background job processor",
    long_description=open("README.md").read(),
    long_description_content_type="text/markdown",
    author="Sidekiq Python Contributors",
    license="LGPL-3.0",
    packages=find_packages(),
    python_requires=">=3.8",
    install_requires=[
        "redis>=4.0",
    ],
    entry_points={
        "console_scripts": [
            "sidekiq-py=sidekiq.cli:main",
        ],
    },
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: GNU Lesser General Public License v3 (LGPLv3)",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Topic :: Software Development :: Libraries",
        "Topic :: System :: Distributed Computing",
    ],
)
