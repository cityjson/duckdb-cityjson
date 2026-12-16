#include "cityjson/copy_source_ref.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include <vector>

namespace duckdb {
namespace cityjson {

namespace {

void Collect(const QueryNode &node, std::vector<CopySourceRef> &out);

void CollectFromTableRef(const TableRef &ref, std::vector<CopySourceRef> &out) {
	switch (ref.type) {
	case TableReferenceType::TABLE_FUNCTION: {
		auto &fn = ref.Cast<TableFunctionRef>();
		if (!fn.function || fn.function->GetExpressionType() != ExpressionType::FUNCTION) {
			return;
		}
		auto &call = fn.function->Cast<FunctionExpression>();

		// Only the read functions name a path we can reopen. Anything else in a
		// table function position (a read_csv, a range, a join) names no CityJSON file.
		static const char *const kReadFunctions[] = {"read_cityjson", "read_cityjsonseq", "read_flatcitybuf",
		                                             "read_obj", "read_citygml"};
		bool is_read_function = false;
		for (auto *name : kReadFunctions) {
			if (call.FunctionName() == name) {
				is_read_function = true;
				break;
			}
		}
		if (!is_read_function) {
			return;
		}

		CopySourceRef found;
		found.kind = ReaderKindForFunction(call.FunctionName().GetIdentifierName());

		// Only a string literal path is recoverable. A computed or parameterised
		// argument is not knowable at bind time, and a wrong guess is worse than none.
		auto &arguments = call.GetArguments();
		auto string_literal = [](const FunctionArgument &argument) -> optional_ptr<const Literal> {
			auto &expression = argument.GetExpression();
			if (expression.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				return nullptr;
			}
			auto &literal = expression.Cast<ConstantExpression>().GetLiteral();
			return literal.kind == LiteralKind::STRING ? &literal : nullptr;
		};
		// The path is the first argument, or the one named `path`.
		optional_ptr<const FunctionArgument> path_argument;
		for (auto &argument : arguments) {
			if (argument.HasName() ? argument.GetName() == "path" : &argument == &arguments[0]) {
				path_argument = &argument;
				break;
			}
		}
		if (!path_argument) {
			return;
		}
		auto path = string_literal(*path_argument);
		if (!path) {
			return;
		}
		found.path = path->text;

		// Only the `appearance` named parameter matters here.
		for (auto &argument : arguments) {
			if (argument.GetName() != "appearance") {
				continue;
			}
			auto appearance = string_literal(argument);
			if (appearance) {
				found.sidecar_appearance = StringUtil::Lower(appearance->text) == "sidecar";
			}
		}
		out.push_back(std::move(found));
		return;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		if (join.left) {
			CollectFromTableRef(*join.left, out);
		}
		if (join.right) {
			CollectFromTableRef(*join.right, out);
		}
		return;
	}
	case TableReferenceType::SUBQUERY: {
		auto &sub = ref.Cast<SubqueryRef>();
		if (sub.subquery && sub.subquery->node) {
			Collect(*sub.subquery->node, out);
		}
		return;
	}
	default:
		// BASE_TABLE and everything else names no file. `COPY my_table TO ...` lands
		// here, which is why the explicit metadata_from option exists.
		return;
	}
}

void Collect(const QueryNode &node, std::vector<CopySourceRef> &out) {
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select = node.Cast<SelectNode>();
		if (select.from_table) {
			CollectFromTableRef(*select.from_table, out);
		}
		return;
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &setop = node.Cast<SetOperationNode>();
		for (auto &child : setop.children) {
			if (child) {
				Collect(*child, out);
			}
		}
		return;
	}
	default:
		return;
	}
}

} // namespace

std::optional<CopySourceRef> FindCopySourceRef(const QueryNode &node) {
	std::vector<CopySourceRef> found;
	Collect(node, found);
	if (found.size() != 1) {
		// Zero: nothing to inherit from. More than one: which source's CRS would we
		// claim? Both answers are "do not guess".
		return std::nullopt;
	}
	return found[0];
}

} // namespace cityjson
} // namespace duckdb
