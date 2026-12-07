from setuptools import setup

setup(
    name='bioindex',
    version='0.2',
    packages=[
        'bioindex',
        'bioindex.api',
        'bioindex.lib',
        'bioindex.middleware',
    ],
    py_modules=[
        'bioindex.main',
        'bioindex.server',
    ],
    # >=3.10 because orjson publishes no wheel below it (and botocore 1.44, the
    # boto floor below, requires 3.10 too). Deliberately no upper bound: this
    # constrains everything that installs bioindex, and the code itself has no
    # ceiling - the containerised deployment runs it on 3.12. An earlier <3.12
    # came from requirements.txt pinning botocore 1.20, which cannot import
    # there; that is a property of those pins, not of bioindex, and the
    # install_requires floors resolve to a working botocore on 3.12.
    python_requires='>=3.10',
    install_requires=[
        'aiofiles>=0.6',
        # 1.44 for S3 conditional writes (IfNoneMatch), which exports use to
        # claim an object without overwriting a concurrent writer's
        'botocore>=1.44.19',
        'boto3>=1.44.19',
        'click>=7.0',
        # signs CloudFront export urls
        'cryptography>=51',
        'fastapi>=0.124.4',
        'graphql-core>=3.0',
        'mcp>=2.3,<3',
        'orjson>=3.11.6',
        'pydantic>=2.12,<3',
        'pymysql>=1.1.1',
        'python-dotenv>=1.2.2',
        'pyyaml>=6.0',
        'requests>=2.33.0',
        'rich>=10.0',
        'smart_open>=5.0',
        'sqlalchemy>=1.4',
        'uvicorn>=0.31.1',
    ],
    entry_points={
        'console_scripts': ['bioindex=bioindex.main:main'],
    },
    author='Jeffrey Massung',
    author_email='jmassung@broadinstitute.org',
    description='HuGe BioIndex',
    keywords='huge bioindex broad broadinstitute',
    url='https://github.com/broadinstitute/dig-bioindex',
    project_urls={
        'Issues': 'https://github.com/broadinstitute/dig-bioindex/issues',
        'Source': 'https://github.com/broadinstitute/dig-bioindex',
    },
    license='BSD3',
)
