// The lock on reads (doc 15 s4). A Spark extension of the engine: it cannot be taken off from a session.
//
// Unity Catalog decides on tables by name. Spark can also read a file by its path, with the MinIO key of the engine, and run Java. So a statement passes only
// when it is on the short lists below: reads of tables that Unity Catalog gave, and the commands that show what there is. What is not listed is refused.
package io.github.aml.sql

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.analysis.{ResolvedNamespace, ResolvedTable}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaLogFileIndex
import org.apache.spark.sql.execution.command.SetCommand
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}

object ReadOnlyGuard {
  private lazy val catalogs: Set[String] = sys.env.getOrElse("AML_SQL_CATALOGS", "").split(',').map(_.trim).filter(_.nonEmpty).toSet

  private val Commands = Set("ShowNamespaces", "ShowTables", "ShowTablesCommand", "ShowColumns", "ShowColumnsCommand", "ShowCatalogsCommand", "ShowCurrentNamespaceCommand",
    "ShowFunctions", "ShowFunctionsCommand", "ShowViews", "ShowViewsCommand", "DescribeRelation", "DescribeColumn", "DescribeTableCommand", "DescribeColumnCommand",
    "DescribeQueryCommand", "DescribeFunctionCommand", "SetCatalogAndNamespace", "SetNamespaceCommand", "SetCatalogCommand", "ExplainCommand")
  private val Session = Set("aml.sql.user", "aml.sql.token")
  /** The settings a person may change with SET. */
  private val Settings = Set("spark.sql.session.timeZone", "spark.sql.shuffle.partitions", "spark.sql.ansi.enabled")
  /** The last two are the state of a Delta table, that Delta has read before: SQL cannot make them. */
  private val Leaves = Set("OneRowRelation", "LocalRelation", "Range", "CTERelationRef", "CommandResult", "LogicalRDD", "ExternalRDD")
  /** Functions that call Java. */
  private val Functions = Set("CallMethodViaReflection", "TryReflect")
  /** What a query is made of. The last two lines are the queries with which Delta reads its log. */
  private val Operators = Set("Project", "Filter", "Aggregate", "Join", "LateralJoin", "Sort", "GlobalLimit", "LocalLimit", "Offset", "Tail", "Distinct", "Deduplicate", "Union",
    "Intersect", "Except", "SubqueryAlias", "Window", "Generate", "Expand", "Pivot", "Unpivot", "Sample", "WithCTE", "CTERelationDef", "Repartition",
    "RepartitionByExpression", "RebalancePartitions", "ResolvedHint", "ReturnAnswer",
    "SerializeFromObject", "DeserializeToObject", "MapElements", "MapPartitions", "TypedFilter", "AppendColumns", "AppendColumnsWithObject", "MapGroups", "CoGroup",
    "CollectMetrics")

  private def refuse(what: String): Nothing = throw new SecurityException(s"the SQL engine only reads tables of Unity Catalog: $what is not allowed")

  private def name(node: AnyRef): String = node.getClass.getSimpleName.stripSuffix("$")

  private def fromCatalog(catalog: Option[String], parts: Seq[String]): Unit =
    if (!catalog.exists(catalogs) || parts.exists(_.contains("/"))) {
      val what = if (parts.isEmpty) "a path" else (catalog.toSeq ++ parts).mkString(".")
      refuse(s"reading $what")
    }

  /** Where the rows come from: a table that Unity Catalog gave, or the log of Delta. */
  def checkSource(node: LogicalPlan): Unit = node match {
    // Delta reads its own log with queries of its own; nothing in SQL makes a relation on this kind of index
    case LogicalRelation(HadoopFsRelation(_: DeltaLogFileIndex, _, _, _, _, _), _, _, _) =>
    case relation: LogicalRelation =>
      val id = relation.catalogTable.map(_.identifier)
      fromCatalog(id.flatMap(_.catalog), id.map(_.table).toSeq)
    case relation: DataSourceV2Relation => fromCatalog(relation.catalog.map(_.name), relation.identifier.map(_.name).toSeq)
    case scan: DataSourceV2ScanRelation => checkSource(scan.relation)
    case _ =>
  }

  /** Every node of the statement, with the queries inside its expressions (a subquery is not a child of the plan). */
  def check(plan: LogicalPlan): Unit = plan.foreach { node =>
    node match {
      case SetCommand(None) | SetCommand(Some((_, None))) =>
      // written once by SessionGate while the connection opens; a statement of a person always has the user of its session
      case SetCommand(Some((key, _))) if Session(key) && SparkContext.getOrCreate().getLocalProperty("kyuubi.session.user") == null =>
      case SetCommand(Some((key, _))) => if (!Settings(key)) refuse(s"SET $key")
      case ResolvedNamespace(catalog, _) => if (!catalogs(catalog.name) && catalog.name != "spark_catalog") refuse(s"the catalog ${catalog.name}")
      case table: ResolvedTable => fromCatalog(Some(table.catalog.name), table.identifier.namespace.toSeq :+ table.identifier.name)
      case _: LogicalRelation | _: DataSourceV2Relation | _: DataSourceV2ScanRelation => checkSource(node)
      case command: Command => if (!Commands(name(command))) refuse(name(command))
      case leaf: LeafNode => if (!Leaves(name(leaf))) refuse(name(leaf))
      case operator => if (!Operators(name(operator))) refuse(name(operator))
    }
    node.expressions.foreach(_.foreach {
      case query: SubqueryExpression => check(query.plan)
      case function => if (Functions(name(function))) refuse("calling Java")
    })
  }
}

object SourcesOnly extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan.foreach(ReadOnlyGuard.checkSource)
    plan
  }
}

class ReadOnlyGuard extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    // Spark looks for its own errors before it asks a check rule, and one of them lists the columns of a file: so a path is refused one step earlier too
    extensions.injectPostHocResolutionRule(_ => SourcesOnly)
    extensions.injectCheckRule(_ => ReadOnlyGuard.check)
  }
}
