// The connector of Unity Catalog, as the tools of people need it: Kyuubi looks for schemas inside each schema when a tool draws its tree, and the connector
// answers that with an error. Unity Catalog has none, so the answer is an empty list.
package io.github.aml.sql

import io.unitycatalog.spark.UCSingleCatalog

class PersonCatalog extends UCSingleCatalog {
  override def listNamespaces(parent: Array[String]): Array[Array[String]] = if (parent.isEmpty) super.listNamespaces(parent) else Array.empty
}
