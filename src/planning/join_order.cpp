#include "duckskein/planning/join_order.hpp"

#include "duckdb/optimizer/join_order/query_graph_manager.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// What the whole statement tells about the relations. DuckDB has not removed the columns yet that it does not use.
struct StatementInfo {
	struct Column {
		double bytes = 0;
		idx_t uses = 0;
	};
	column_binding_map_t<Column> columns;
	// Tables, and everything made of rows that only the Coordinator can read.
	unordered_set<TableIndex> on_coordinator;
	// Balanced Hive partition key sets available at zero extra cost for each single-table scan or passthrough view.
	unordered_map<TableIndex, vector<vector<ColumnBinding>>> partition_keys;
	// For single-output-side SEMI/ANTI joins, each kept table index paired with the dropped side's table indices.
	// If none of a dropped side's table indices exist in the current enumerator's relation_mapping, the kept table
	// index represents that opaque composite SEMI/ANTI join and must not be credited as Hive-partitioned.
	unordered_map<TableIndex, vector<vector<TableIndex>>> semi_join_partners;
};

// Join keys that must have equal values in the result have the same bit.
using KeySet = uint64_t;

// Where the rows of a partial result are.
struct Placement {
	bool on_coordinator = false;
	// If they are divided among the Workers: the keys whose hash selects the Worker, or none if nothing is known.
	KeySet hash_keys = 0;

	bool operator==(const Placement &other) const {
		return on_coordinator == other.on_coordinator && hash_keys == other.hash_keys;
	}
};

// The best way to join a set of relations so that the result has this placement
struct Candidate {
	unique_ptr<DPJoinNode> node;
	Placement placement;
	// The candidates for the inputs
	Placement left;
	Placement right;
};

struct PartialResult {
	double row_bytes = 0;
	vector<Candidate> candidates;
};

// The equality conditions of a join
struct JoinKeys {
	// Whether there are any. Not all of them have a bit.
	bool found = false;
	vector<pair<KeySet, KeySet>> bits;

	KeySet All(JoinSide side) const {
		KeySet result = 0;
		for (const auto &key : bits) {
			result |= side == JoinSide::LEFT ? key.first : key.second;
		}
		return result;
	}
	// Returns the keys of the other side that are equal to `keys` of this side. None if one of them is no join key.
	KeySet GetPartner(JoinSide side, KeySet keys) const {
		KeySet result = 0;
		KeySet known = 0;
		for (const auto &key : bits) {
			const auto own = side == JoinSide::LEFT ? key.first : key.second;
			if (own & keys) {
				known |= own;
				result |= side == JoinSide::LEFT ? key.second : key.first;
			}
		}
		return known == keys ? result : 0;
	}
};

JoinType GetJoinType(const DPJoinNode &node) {
	if (!node.join_operator) {
		return JoinType::INNER;
	}
	switch (node.join_operator->type) {
	case JoinOrderOperatorType::LEFT:
		return JoinType::LEFT;
	case JoinOrderOperatorType::SEMI:
		return JoinType::SEMI;
	case JoinOrderOperatorType::ANTI:
		return JoinType::ANTI;
	default:
		return JoinType::INNER;
	}
}

// DuckDB keeps the cheapest join tree for each set of relations. A more expensive one can be better for the joins above
// it, if it leaves the rows where they need them. So this keeps the cheapest one for every placement of the result.
class ClusterPlanEnumerator : public PlanEnumerator {
public:
	ClusterPlanEnumerator(QueryGraphManager &query_graph_manager, CostModel &cost_model,
	                      const QueryGraphEdges &query_graph, const StatementInfo &statement_p, idx_t worker_count_p,
	                      double max_broadcast_bytes_p)
	    : PlanEnumerator(query_graph_manager, cost_model, query_graph), statement(statement_p),
	      worker_count(worker_count_p), max_broadcast_bytes(max_broadcast_bytes_p) {
		CollectColumns();
		for (const auto &equality_class : query_graph_manager.GetPredicateModel().GetEqualityClasses()) {
			const auto bit = NextKeyBit();
			for (const auto &column : equality_class.columns) {
				key_bits.emplace(column, bit);
			}
		}
	}

	void InitLeafPlans() override {
		PlanEnumerator::InitLeafPlans();
		for (const auto &plan : plans) {
			auto &result = results[plan.first];
			result.row_bytes = GetRowBytes(plan.first);
			result.candidates.emplace_back();
			result.candidates[0].node = make_uniq<DPJoinNode>(*plan.second);
		}
		unordered_map<idx_t, idx_t> relation_table_counts;
		for (const auto &entry : query_graph_manager.relation_manager.relation_mapping) {
			relation_table_counts[entry.second.index]++;
		}
		for (const auto &entry : query_graph_manager.relation_manager.relation_mapping) {
			auto &relation = query_graph_manager.set_manager.GetJoinRelation(entry.second);
			auto &result = results.at(relation);
			if (statement.on_coordinator.count(entry.first)) {
				result.candidates[0].placement.on_coordinator = true;
				continue;
			}
			// Composite relations (e.g. non-reorderable ASOF/RIGHT/FULL joins, windows, aggregates, unions) map
			// multiple TableIndexes to the same relation; a bare LogicalGet or surviving single-table
			// LogicalProjection maps exactly one TableIndex.
			if (relation_table_counts[entry.second.index] != 1) {
				continue;
			}
			const auto partner_it = statement.semi_join_partners.find(entry.first);
			if (partner_it != statement.semi_join_partners.end()) {
				const auto &mapping = query_graph_manager.relation_manager.relation_mapping;
				bool opaque_composite = false;
				for (const auto &dropped_tables : partner_it->second) {
					const bool partner_present = std::any_of(dropped_tables.begin(), dropped_tables.end(),
					                                         [&](TableIndex t) { return mapping.count(t) > 0; });
					if (!partner_present) {
						opaque_composite = true;
						break;
					}
				}
				if (opaque_composite) {
					continue;
				}
			}
			const auto part_it = statement.partition_keys.find(entry.first);
			if (part_it == statement.partition_keys.end()) {
				continue;
			}
			for (const auto &bindings : part_it->second) {
				KeySet bits = 0;
				bool all_known = true;
				for (const auto &binding : bindings) {
					ColumnBinding normalized;
					const auto bit_it = query_graph_manager.relation_manager.TryNormalizeBinding(binding, normalized) &&
					                            normalized.table_index.index == entry.second.index
					                        ? key_bits.find(normalized)
					                        : key_bits.end();
					if (bit_it == key_bits.end() || bit_it->second == 0) {
						all_known = false;
						break;
					}
					bits |= bit_it->second;
				}
				if (all_known && bits != 0) {
					const auto &leaf = *result.candidates[0].node;
					AddCandidate(result, leaf, Placement {false, bits}, Placement {}, Placement {});
				}
			}
		}
	}

	bool SolveJoinOrder() override {
		if (!PlanEnumerator::SolveJoinOrder()) {
			return false;
		}
		unordered_set<RelationIndex> relations;
		for (idx_t i = 0; i < query_graph_manager.relation_manager.NumRelations(); i++) {
			relations.insert(RelationIndex(i));
		}
		auto &all = query_graph_manager.set_manager.GetJoinRelation(relations);
		Choose(all, FindCheapest(results.at(all)).placement);
		return true;
	}

protected:
	optional_ptr<DPJoinNode> EmitPair(JoinRelationSet &left, JoinRelationSet &right,
	                                  const vector<reference<NeighborInfo>> &info) override {
		auto &set = query_graph_manager.set_manager.Union(left, right);
		const auto &left_plan = *plans.at(left);
		const auto &right_plan = *plans.at(right);
		const auto node = CreateJoinTree(set, info, *plans.at(left), *plans.at(right));
		if (!node) {
			return nullptr;
		}
		const double join_cost = node->cost - left_plan.cost - right_plan.cost;
		const auto &left_result = results.at(left);
		const auto &right_result = results.at(right);
		const auto type = GetJoinType(*node);
		const auto keys = GetJoinKeys(*node);

		auto &result = results[set];
		if (result.candidates.empty()) {
			result.row_bytes = GetRowBytes(set);
		}
		for (const auto &left_input : left_result.candidates) {
			for (const auto &right_input : right_result.candidates) {
				const auto add = [&](double cost, Placement placement) {
					node->cost = left_input.node->cost + right_input.node->cost + cost;
					AddCandidate(result, *node, placement, left_input.placement, right_input.placement);
				};
				JoinInputs(type, keys, left_input, left_result.row_bytes, right_input, right_result.row_bytes,
				           join_cost, add);
			}
		}
		plans[set] = make_uniq<DPJoinNode>(*FindCheapest(result).node);
		return plans[set].get();
	}

private:
	void CollectColumns() {
		column_binding_map_t<idx_t> positions;
		for (const auto &entry : statement.columns) {
			const auto relation = query_graph_manager.relation_manager.relation_mapping.find(entry.first.table_index);
			if (relation != query_graph_manager.relation_manager.relation_mapping.end()) {
				positions.emplace(entry.first, columns.size());
				columns.push_back({query_graph_manager.set_manager.GetJoinRelation(relation->second),
				                   entry.second.bytes,
				                   entry.second.uses,
				                   {}});
			}
		}
		for (const auto &predicate : query_graph_manager.GetPredicateModel().GetPredicates()) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *predicate.get().GetFilter().filter, [&](const BoundColumnRefExpression &column) {
				    const auto position = positions.find(column.Binding());
				    if (position != positions.end()) {
					    columns[position->second].predicates.push_back(predicate.get().GetSet());
				    }
			    });
		}
	}

	// The size of a row of the joined relations. It has no columns that only the predicates of these joins need.
	double GetRowBytes(const JoinRelationSet &set) const {
		double bytes = 0;
		for (const auto &column : columns) {
			if (!JoinRelationSet::IsSubset(set, column.relation)) {
				continue;
			}
			const auto applied = std::count_if(
			    column.predicates.begin(), column.predicates.end(),
			    [&](const JoinRelationSet &predicate) { return JoinRelationSet::IsSubset(set, predicate); });
			if (static_cast<idx_t>(applied) < column.uses) {
				bytes += column.bytes;
			}
		}
		return bytes;
	}

	// Calls `add` with the cost and the placement of the result for every way to bring matching rows together. The cost
	// of the join itself is the one of DuckDB, the number of rows that it returns.
	template <class ADD>
	void JoinInputs(JoinType type, const JoinKeys &keys, const Candidate &left, double left_row_bytes,
	                const Candidate &right, double right_row_bytes, double join_cost, const ADD &add) const {
		const double left_rows = left.node->cardinality.GetDouble();
		const double right_rows = right.node->cardinality.GetDouble();
		const double left_bytes = left_rows * left_row_bytes;
		const double right_bytes = right_rows * right_row_bytes;
		const bool left_on_coordinator = left.placement.on_coordinator;
		const bool right_on_coordinator = right.placement.on_coordinator;

		// What the Coordinator does alone takes as long as if every Worker did it.
		const auto alone = static_cast<double>(worker_count);
		const double gathered_bytes = (left_on_coordinator ? 0 : left_bytes) + (right_on_coordinator ? 0 : right_bytes);
		add(alone * (join_cost + CostOfMoving(gathered_bytes)), Placement {true, 0});

		const bool can_partition = keys.found && !left_on_coordinator && !right_on_coordinator;
		const auto may_copy = [&](double bytes) {
			return !can_partition || bytes <= max_broadcast_bytes;
		};
		// DuckDB may still swap the sides of an inner join, so that the Coordinator can send either of them.
		if (!left_on_coordinator && CanReplicate(type, JoinSide::RIGHT) && may_copy(right_bytes)) {
			const double bytes = right_on_coordinator ? alone * right_bytes : right_bytes;
			add(join_cost + CostOfCopying(right_rows, bytes, worker_count), left.placement);
		}
		if (!right_on_coordinator && CanReplicate(type, JoinSide::LEFT) && may_copy(left_bytes)) {
			const double bytes = left_on_coordinator ? alone * left_bytes : left_bytes;
			add(join_cost + CostOfCopying(left_rows, bytes, worker_count), right.placement);
		}
		if (!can_partition) {
			return;
		}
		// The rows go to the Worker that the hash of their keys selects. A side that is there already can stay.
		add(join_cost + CostOfMoving(left_bytes + right_bytes), Placement {false, keys.All(JoinSide::LEFT)});
		if (const auto partner = keys.GetPartner(JoinSide::RIGHT, right.placement.hash_keys)) {
			const auto moved_bytes = left.placement.hash_keys == partner ? 0 : left_bytes;
			add(join_cost + CostOfMoving(moved_bytes), Placement {false, partner});
		}
		if (keys.GetPartner(JoinSide::LEFT, left.placement.hash_keys)) {
			add(join_cost + CostOfMoving(right_bytes), left.placement);
		}
	}

	static void AddCandidate(PartialResult &result, const DPJoinNode &node, Placement placement, Placement left,
	                         Placement right) {
		auto same_placement =
		    std::find_if(result.candidates.begin(), result.candidates.end(),
		                 [&](const Candidate &candidate) { return candidate.placement == placement; });
		if (same_placement == result.candidates.end()) {
			result.candidates.emplace_back();
			same_placement = result.candidates.end() - 1;
		} else if (same_placement->node->cost <= node.cost) {
			return;
		}
		same_placement->node = make_uniq<DPJoinNode>(node);
		same_placement->placement = placement;
		same_placement->left = left;
		same_placement->right = right;
	}

	static const Candidate &FindCheapest(const PartialResult &result) {
		return *std::min_element(
		    result.candidates.begin(), result.candidates.end(),
		    [](const Candidate &left, const Candidate &right) { return left.node->cost < right.node->cost; });
	}

	// Puts the join tree of a candidate into the plans that DuckDB builds the result from.
	void Choose(JoinRelationSet &set, Placement placement) {
		const auto &candidates = results.at(set).candidates;
		const auto &chosen = *std::find_if(candidates.begin(), candidates.end(), [&](const Candidate &candidate) {
			return candidate.placement == placement;
		});
		plans[set] = make_uniq<DPJoinNode>(*chosen.node);
		if (!chosen.node->is_leaf) {
			Choose(chosen.node->left_set, chosen.left);
			Choose(chosen.node->right_set, chosen.right);
		}
	}

	JoinKeys GetJoinKeys(const DPJoinNode &node) {
		JoinKeys keys;
		for (const auto &predicate : node.predicates) {
			AddJoinKey(node, predicate.get(), keys);
		}
		if (node.join_operator) {
			const auto &model = query_graph_manager.GetPredicateModel();
			for (const auto index : node.join_operator->costing_predicate_indices) {
				if (const auto predicate = model.GetPredicateByFilterIndex(index)) {
					AddJoinKey(node, *predicate, keys);
				}
			}
		}
		return keys;
	}

	void AddJoinKey(const DPJoinNode &node, const JoinPredicate &predicate, JoinKeys &keys) {
		if ((predicate.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		     predicate.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
		    !predicate.HasValidJoinEndpoints()) {
			return;
		}
		keys.found = true;
		if (!predicate.HasValidEqualityBindings()) {
			return;
		}
		const bool swapped = !JoinRelationSet::IsSubset(node.left_set, predicate.GetLeftSet());
		const auto left = GetKeyBit(predicate.GetEqualityBinding(!swapped));
		const auto right = GetKeyBit(predicate.GetEqualityBinding(swapped));
		if (left && right) {
			keys.bits.emplace_back(left, right);
		}
	}

	KeySet GetKeyBit(const ColumnBinding &column) {
		const auto entry = key_bits.find(column);
		return entry != key_bits.end() ? entry->second : key_bits.emplace(column, NextKeyBit()).first->second;
	}

	// Returns no bit if there are too many keys. It is then not known that rows are partitioned by them.
	KeySet NextKeyBit() {
		const auto bit = next_key_bit;
		next_key_bit <<= 1;
		return bit;
	}

	struct Column {
		reference<JoinRelationSet> relation;
		double bytes;
		idx_t uses;
		// The relations of each predicate that uses it, once for each use
		vector<reference<JoinRelationSet>> predicates;
	};

	const StatementInfo &statement;
	const idx_t worker_count;
	const double max_broadcast_bytes;
	vector<Column> columns;
	column_binding_map_t<KeySet> key_bits;
	KeySet next_key_bit = 1;
	reference_map_t<JoinRelationSet, PartialResult> results;
};

class ClusterJoinOrderSearch : public JoinOrderSearch {
public:
	ClusterJoinOrderSearch(ClientContext &context_p, const LogicalOperator &plan, idx_t worker_count_p,
	                       double max_broadcast_bytes_p)
	    : context(context_p), worker_count(worker_count_p), max_broadcast_bytes(max_broadcast_bytes_p) {
		ReadStatement(plan);
	}

	unique_ptr<PlanEnumerator> CreateEnumerator(QueryGraphManager &query_graph_manager, CostModel &cost_model,
	                                            const QueryGraphEdges &query_graph) override {
		return make_uniq<ClusterPlanEnumerator>(query_graph_manager, cost_model, query_graph, statement, worker_count,
		                                        max_broadcast_bytes);
	}

private:
	struct SubtreeInfo {
		bool on_coordinator = false;
		vector<vector<ColumnBinding>> partition_keys;
		vector<TableIndex> tables;
	};

	static vector<vector<ColumnBinding>> ProjectPartitionKeys(const LogicalProjection &proj,
	                                                          const vector<vector<ColumnBinding>> &child_keys) {
		vector<vector<ColumnBinding>> mapped;
		for (const auto &key_set : child_keys) {
			vector<ColumnBinding> out;
			out.reserve(key_set.size());
			bool all_found = true;
			for (const auto &binding : key_set) {
				optional_idx projected_col;
				for (idx_t i = 0; i < proj.expressions.size(); i++) {
					if (proj.expressions[i]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
					    proj.expressions[i]->Cast<BoundColumnRefExpression>().Binding() == binding) {
						projected_col = i;
						break;
					}
				}
				if (!projected_col.IsValid()) {
					all_found = false;
					break;
				}
				out.emplace_back(proj.table_index, ProjectionIndex(projected_col.GetIndex()));
			}
			if (all_found && !out.empty()) {
				mapped.push_back(std::move(out));
			}
		}
		return mapped;
	}

	// Walks the logical plan bottom-up to collect Coordinator-bound tables, column widths, and single-table Hive
	// partition placements (propagated through row-wise filters and views/projections).
	SubtreeInfo ReadStatement(const LogicalOperator &op) {
		SubtreeInfo info;
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			const auto &cte = op.Cast<LogicalMaterializedCTE>();
			const auto body_info = ReadStatement(*cte.children[0]);
			const auto prev = cte_on_coordinator.find(cte.table_index);
			const bool had_prev = prev != cte_on_coordinator.end();
			const bool prev_val = had_prev ? prev->second : false;
			cte_on_coordinator[cte.table_index] = body_info.on_coordinator;
			const auto consumer_info = ReadStatement(*cte.children[1]);
			if (had_prev) {
				cte_on_coordinator[cte.table_index] = prev_val;
			} else {
				cte_on_coordinator.erase(cte.table_index);
			}
			info.on_coordinator = body_info.on_coordinator || consumer_info.on_coordinator;
			info.tables.insert(info.tables.end(), body_info.tables.begin(), body_info.tables.end());
			info.tables.insert(info.tables.end(), consumer_info.tables.begin(), consumer_info.tables.end());
		} else {
			vector<SubtreeInfo> child_infos;
			child_infos.reserve(op.children.size());
			for (const auto &child : op.children) {
				child_infos.push_back(ReadStatement(*child));
				info.on_coordinator |= child_infos.back().on_coordinator;
				info.tables.insert(info.tables.end(), child_infos.back().tables.begin(),
				                   child_infos.back().tables.end());
			}
			switch (op.type) {
			case LogicalOperatorType::LOGICAL_GET:
				info.on_coordinator = !ReadsFiles(op);
				if (!info.on_coordinator) {
					const auto &get = op.Cast<LogicalGet>();
					EstimateRowsByFileSize(context, get);
					info.partition_keys =
					    FindBalancedLogicalPartitions(context, get, NumericCast<uint32_t>(worker_count));
					if (!info.partition_keys.empty()) {
						statement.partition_keys.emplace(get.table_index, info.partition_keys);
					}
					info.tables.push_back(get.table_index);
				}
				break;
			case LogicalOperatorType::LOGICAL_FILTER:
			case LogicalOperatorType::LOGICAL_SECURE_VIEW:
				if (!child_infos.empty()) {
					info.partition_keys = std::move(child_infos[0].partition_keys);
				}
				break;
			case LogicalOperatorType::LOGICAL_PROJECTION:
				if (child_infos.size() == 1 && !child_infos[0].partition_keys.empty()) {
					const auto &proj = op.Cast<LogicalProjection>();
					info.partition_keys = ProjectPartitionKeys(proj, child_infos[0].partition_keys);
					if (!info.partition_keys.empty()) {
						statement.partition_keys.emplace(proj.table_index, info.partition_keys);
					}
					info.tables.push_back(proj.table_index);
				}
				break;
			case LogicalOperatorType::LOGICAL_LIMIT:
			case LogicalOperatorType::LOGICAL_SAMPLE:
			case LogicalOperatorType::LOGICAL_TOP_N:
			case LogicalOperatorType::LOGICAL_ORDER_BY:
			case LogicalOperatorType::LOGICAL_DISTINCT:
				// An ordering, deduplicating, or row-slicing operator directly over a single scan (not over a join)
				// breaks its file partitioning.
				if (child_infos.size() == 1 && !child_infos[0].partition_keys.empty()) {
					for (const auto &table : child_infos[0].tables) {
						statement.partition_keys.erase(table);
					}
				}
				break;
			case LogicalOperatorType::LOGICAL_ANY_JOIN:
				// LogicalAnyJoin is always non-reorderable (lowering to BlockwiseNLJoin) and never preserves a direct
				// single-scan child's Hive partitioning, without stripping inner multi-way joins below a child
				// optimizer.
				for (const auto &child_info : child_infos) {
					if (!child_info.partition_keys.empty()) {
						for (const auto &table : child_info.tables) {
							statement.partition_keys.erase(table);
						}
					}
				}
				break;
			case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
			case LogicalOperatorType::LOGICAL_DELIM_JOIN:
				if (child_infos.size() == 2) {
					const auto join_type = op.Cast<LogicalJoin>().join_type;
					const bool left_only = join_type == JoinType::SEMI || join_type == JoinType::ANTI;
					const bool right_only = join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI;
					if (left_only || right_only) {
						const idx_t kept = left_only ? 0 : 1;
						const idx_t dropped = left_only ? 1 : 0;
						if (!child_infos[kept].partition_keys.empty() && !child_infos[dropped].tables.empty()) {
							for (const auto &table : child_infos[kept].tables) {
								if (statement.partition_keys.count(table)) {
									statement.semi_join_partners[table].push_back(child_infos[dropped].tables);
								}
							}
						}
					}
				}
				break;
			case LogicalOperatorType::LOGICAL_CTE_REF: {
				const auto &ref = op.Cast<LogicalCTERef>();
				const auto it = cte_on_coordinator.find(ref.cte_index);
				info.on_coordinator = it == cte_on_coordinator.end() ? true : it->second;
				break;
			}
			case LogicalOperatorType::LOGICAL_DELIM_GET:
				info.on_coordinator = true;
				break;
			default:
				break;
			}
		}
		for (const auto &index : op.GetTableIndex()) {
			info.tables.push_back(index);
		}
		if (info.on_coordinator) {
			for (const auto &index : op.GetTableIndex()) {
				statement.on_coordinator.insert(index);
			}
		}
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expression) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    **expression, [&](const BoundColumnRefExpression &column) {
				    auto &used = statement.columns[column.Binding()];
				    used.bytes = EstimateValueBytes(column.GetReturnType());
				    used.uses++;
			    });
		});
		return info;
	}

	ClientContext &context;
	const idx_t worker_count;
	const double max_broadcast_bytes;
	StatementInfo statement;
	unordered_map<TableIndex, bool> cte_on_coordinator;
};

} // namespace

unique_ptr<JoinOrderSearch> MakeJoinOrderSearch(ClientContext &context, const LogicalOperator &statement,
                                                idx_t worker_count, double max_broadcast_bytes) {
	return make_uniq<ClusterJoinOrderSearch>(context, statement, worker_count, max_broadcast_bytes);
}

} // namespace duckskein
} // namespace duckdb
