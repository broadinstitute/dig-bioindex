"""
The portal metadata queries, with no web layer in them.

The HTTP routes and the agent tools both answer from these, so each can be
used without importing the other's transport.
"""
from sqlalchemy import text

from .utils import profile


def fetch_added_phenotypes(portal, include: list):
    """
    Returns named phenotypes specified by include
    """
    escaped_param_names = [name.replace(' ', '').replace('-', '_') for name in include]
    format_strings = ','.join([f":{name}" for name in escaped_param_names])
    sql = f"SELECT `name`, `description`, `group`, `dichotomous` FROM Phenotypes where `name` in ({format_strings})"

    with portal.connect() as conn:
        resp, query_s = profile(conn.execute, text(sql), dict(zip(escaped_param_names, include)))
        phenotypes = []

        # transform response
        for name, desc, group, dichotomous in resp:
            phenotypes.append(
                {
                    "name": name,
                    "description": desc,
                    "group": group,
                    "dichotomous": dichotomous,
                }
            )

        return phenotypes


def query_phenotypes(portal, q=None):
    """
    The phenotypes for a disease group, or all of them when no group is
    given. Returns the list and the time the query took; an unknown group
    is an empty list and no query at all.
    """
    sql = "SELECT `name`, `description`, `group`, `dichotomous` FROM Phenotypes"

    # groups to match
    groups = None
    include = None
    exclude = None

    with portal.connect() as conn:

        # optionally filter by disease group
        if q and q != "":
            resp = conn.execute(text("SELECT `groups`, include, exclude FROM DiseaseGroups WHERE `name` = :name"),
                                {"name": q})
            rows = resp.fetchone()

            if rows is None:
                return [], ""

            # groups are a comma-separated set
            groups = rows[0].split(",")
            include = rows[1].split(",") if rows[1] else None
            exclude = rows[2].split(",") if rows[2] else None

        # collect phenotype groups by union
        group_params = []
        if groups is not None and groups[0] != '':
            group_params = [f"{group.replace(' ', '').replace('-', '_')}" for group in groups]
            sql = f"({sql} WHERE `group` in ({','.join([':' + param for param in group_params])}))"

        # run the query
        resp, query_s = (
            profile(conn.execute, text(sql), dict(zip(group_params, groups)))
            if groups
            else profile(conn.execute, text(sql))
        )
        phenotypes = []

        # transform response
        for name, desc, group, dichotomous in resp:
            if exclude and name in exclude:
                continue
            phenotypes.append(
                {
                    "name": name,
                    "description": desc,
                    "group": group,
                    "dichotomous": dichotomous,
                }
            )
        if include:
            phenotypes.extend(fetch_added_phenotypes(portal, include))

        return phenotypes, query_s



def query_datasets(portal, q=None):
    """
    The datasets that have a phenotype in a disease group, or in the portal
    when no group is given. Returns the list and the time the queries took.
    """
    # map all the phenotypes for this portal group
    phenotype_rows, query_p = query_phenotypes(portal, q)
    phenotypes = set(p["name"] for p in phenotype_rows)

    # query for datasets
    sql = (
        "SELECT `name`, "
        "       `description`, "
        "       `community`, "
        "       `phenotypes`, "
        "       `ancestry`, "
        "       `ancestry_name`, "
        "       `tech`, "
        "       `subjects`, "
        "       `access`, "
        "       `new`, "
        "       `pmid`, "
        "       `added` "
        "FROM Datasets"
    )

    # get all datasets
    with portal.connect() as conn:
        resp, query_s = profile(conn.execute, text(sql))
        datasets = []

        # filter all the datasets
        for r in resp:
            ps = [p for p in r[3].split(",") if p in phenotypes]

            dataset = {
                "name": r[0],
                "description": r[1],
                "community": r[2],
                "phenotypes": ps,
                "ancestry": r[4],
                "ancestry_name": r[5],
                "tech": r[6],
                "subjects": r[7],
                "access": r[8],
                "new": r[9] != 0,
                "pmid": r[10],
                "added": r[11],
            }

            if len(ps) > 0:
                datasets.append(dataset)

        return datasets, query_s if not isinstance(query_p, float) else query_p + query_s
