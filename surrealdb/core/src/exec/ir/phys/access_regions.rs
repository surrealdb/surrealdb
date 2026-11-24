//! The condition regions of an access op, built from the conjuncts of a filter.
//!
//! A scan that judges part of a statement's predicate itself, such as a `KNN` search, holds those
//! conjuncts as regions of its own. [`conjunct_region`] builds one: a `Clause(Where)` region under
//! the scan whose body is a copy of the cones of the chosen conjuncts of the filter's region,
//! joined by `AND` in the order the filter states them. The filter's own ops are never moved, so
//! the filter keeps the whole predicate.
//!
//! A copy reads what the original reads. A value the filter's region defines is copied; a value
//! defined outside it is shared. A filter's clause reads its own row argument and values defined
//! around the statement, so every shared value is visible where the scan stands; one that is not
//! is an [`IrError::Invariant`].

use smallvec::{SmallVec, smallvec};
use surrealdb_strand::Strand;

use super::access_expr::conjunct_values;
use crate::exec::ir::core::fxhash::{FxHashMap, FxHashSet};
use crate::exec::ir::core::ir::Ir;
use crate::exec::ir::core::op::OpData;
use crate::exec::ir::core::rewriter::{InsertPoint, OpSpec, Rewriter};
use crate::exec::ir::core::value::ValueDef;
use crate::exec::ir::core::walk::{ancestors, ops_in};
use crate::exec::ir::error::IrError;
use crate::exec::ir::expr::ops::{ExprOp, ShortCircuitOp};
use crate::exec::ir::iface::conversion::EliminationReason;
use crate::exec::ir::iface::ids::{BlockId, OpId, RegionId, ValueId};
use crate::exec::ir::iface::region_kind::{ClauseRole, RegionKind};
use crate::exec::ir::iface::types::TypeKnowledge;
use crate::exec::ir::op_kind::OpKind;
use crate::val::Value;

/// The copy of the ops of one region into another.
struct Copy {
	/// The region copied from: a value defined inside it is copied.
	from: RegionId,
	/// The region the copy stands in, which a shared value must be visible from.
	into: RegionId,
	/// The value each copied value became.
	values: FxHashMap<ValueId, ValueId>,
	/// The rows of `from` a rowless copy stands with no value for ([`rowless_value_copy`]): its
	/// block arguments. Empty for any other copy.
	rowless: SmallVec<[ValueId; 2]>,
}

/// Builds a `Clause(Where)` region under `owner` that yields the conjunction of the conjuncts of
/// the `Clause(Where)` region `src` at the positions `selected`, counted from the first conjunct
/// of `src`.
///
/// `owner` stands where `visible_at` stands: a value `src` reads that it does not define must be
/// visible there. The region yields the conjunction under a truthiness coercion where `src` does.
pub(super) fn conjunct_region(
	rw: &mut Rewriter<'_>,
	owner: OpId,
	visible_at: OpId,
	src: RegionId,
	selected: &[usize],
) -> Result<RegionId, IrError> {
	conjunct_region_across(rw, owner, visible_at, &[(src, selected)])
}

/// Builds a `Clause(Where)` region under `owner` that yields the conjunction of the conjuncts the
/// `parts` select, each part a `Clause(Where)` region of a filter and the positions of its
/// conjuncts to take, counted from the first conjunct of that region.
///
/// The parts are the filters of one chain, each judging the rows the one before it passed on, so
/// the conjunction takes the parts in order and a conjunct of a later part is judged only for a
/// row the earlier ones hold, as the filters judge it. Every part's row argument is the new
/// region's. The region yields the conjunction under a truthiness coercion where any part does.
/// The coercion leaves a part that already yields a boolean unchanged.
///
/// `owner` stands where `visible_at` stands: a value a part reads that it does not define is
/// visible there, and one that is not is an [`IrError::Invariant`]. The parts must take the same
/// block arguments, and select at least one conjunct between them.
pub(super) fn conjunct_region_across(
	rw: &mut Rewriter<'_>,
	owner: OpId,
	visible_at: OpId,
	parts: &[(RegionId, &[usize])],
) -> Result<RegionId, IrError> {
	let ir = rw.ir();
	let mut chosen: Vec<(usize, ValueId)> = Vec::new();
	let mut truthy = false;
	for (part, (src, selected)) in parts.iter().enumerate() {
		let (leaves, coerced) = conjunct_values(ir, *src)
			.ok_or(IrError::Stale("a where clause that yields no value"))?;
		truthy |= coerced;
		for at in *selected {
			chosen.push((
				part,
				leaves.get(*at).copied().ok_or(IrError::Stale("a conjunct of the clause"))?,
			));
		}
	}
	let (_, first) = *chosen.first().ok_or(IrError::Stale("a region of no conjunct"))?;
	let (lead, _) = *parts.first().ok_or(IrError::Stale("a region of no clause"))?;
	let lead_block = single_block(ir, lead)?;
	let arg_types: Vec<TypeKnowledge> = ir
		.block(lead_block)
		.map(|block| {
			block
				.args
				.iter()
				.filter_map(|arg| ir.value(*arg).map(|value| value.ty.clone()))
				.collect()
		})
		.unwrap_or_default();
	let mut source_args: Vec<SmallVec<[ValueId; 2]>> = Vec::with_capacity(parts.len());
	for (src, _) in parts {
		let block = single_block(ir, *src)?;
		let args: SmallVec<[ValueId; 2]> =
			ir.block(block).map(|held| held.args.iter().copied().collect()).unwrap_or_default();
		if args.len() != arg_types.len() {
			return Err(IrError::Invariant {
				what: "access_regions::conjunct_region_across: clauses that take different arguments",
			});
		}
		source_args.push(args);
	}
	let frame_of = yield_op(ir, lead).ok_or(IrError::Stale("the yield of a where clause"))?;
	let (frame, snapshot, loc) = {
		let data = ir.op(frame_of).ok_or(IrError::Stale("op"))?;
		(data.frame, data.snapshot, data.loc.clone())
	};
	let into = ir.enclosing_region(visible_at);
	let (region, block) =
		rw.create_region(owner, RegionKind::Clause(ClauseRole::Where), &arg_types)?;
	let args: SmallVec<[ValueId; 2]> =
		rw.ir().block(block).map(|held| held.args.iter().copied().collect()).unwrap_or_default();
	let mut copies: Vec<Copy> = Vec::with_capacity(parts.len());
	for ((src, _), old_args) in parts.iter().zip(&source_args) {
		let mut copy = Copy {
			from: *src,
			into,
			values: FxHashMap::default(),
			rowless: SmallVec::new(),
		};
		for (old, new) in old_args.iter().zip(args.iter()) {
			copy.values.insert(*old, *new);
		}
		copies.push(copy);
	}
	let make = |kind: ExprOp, operands: SmallVec<[ValueId; 4]>| OpSpec {
		kind: OpKind::Expr(kind),
		operands,
		results: smallvec![TypeKnowledge::Unknown],
		frame,
		snapshot,
		loc: loc.clone(),
	};
	let mut acc = copy_value(rw, &mut copies[chosen[0].0], first, InsertPoint::End(block))?;
	for (part, value) in chosen.iter().skip(1) {
		let joined = rw.create(
			InsertPoint::End(block),
			make(
				ExprOp::ShortCircuit {
					op: ShortCircuitOp::And,
				},
				smallvec![acc],
			),
		)?;
		let (_, lazy) = rw.create_region(joined, RegionKind::LazyOperand, &[])?;
		// Copies made inside this lazy operand stand in a region later conjuncts are not nested
		// in, so a later conjunct sharing one of their values copies it again where it stands.
		let outside = copies[*part].values.clone();
		let right = copy_value(rw, &mut copies[*part], *value, InsertPoint::End(lazy))?;
		copies[*part].values = outside;
		rw.create(
			InsertPoint::End(lazy),
			OpSpec {
				kind: OpKind::Expr(ExprOp::Yield),
				operands: smallvec![right],
				results: SmallVec::new(),
				frame,
				snapshot,
				loc: loc.clone(),
			},
		)?;
		acc = result_of(rw.ir(), joined)?;
	}
	if truthy {
		let coerced = rw.create(InsertPoint::End(block), make(ExprOp::Truthy, smallvec![acc]))?;
		acc = result_of(rw.ir(), coerced)?;
	}
	rw.create(
		InsertPoint::End(block),
		OpSpec {
			kind: OpKind::Expr(ExprOp::Yield),
			operands: smallvec![acc],
			results: SmallVec::new(),
			frame,
			snapshot,
			loc,
		},
	)?;
	Ok(region)
}

/// What the values of a source region stand for in a region built from its cone.
pub(super) struct Stands<'a> {
	/// The values that read the new region's one argument.
	pub(super) document: &'a [ValueId],
	/// The values that read `NONE`.
	pub(super) absent: &'a [ValueId],
}

/// Builds a region of kind `kind` under `owner` that takes one argument and yields a copy of the
/// cone of `value`, which the region `src`, or a region inside it, defines.
///
/// A value of `src` that `stands` names is replaced in the copy by the value `stands` gives; every
/// other value of `src` the cone reads is copied with the ops that define it. `owner` stands where
/// `visible_at` stands: a value the cone reads that `src` does not define is visible there, and one
/// that is not is an [`IrError::Invariant`]. A block argument of `src` the cone reads that `stands`
/// does not name has no copy ([`IrError::Stale`]).
pub(super) fn value_region(
	rw: &mut Rewriter<'_>,
	owner: OpId,
	visible_at: OpId,
	kind: RegionKind,
	src: RegionId,
	stands: &Stands<'_>,
	value: ValueId,
) -> Result<RegionId, IrError> {
	let ir = rw.ir();
	let (frame, snapshot, loc) = {
		let at = match ir.value(value).ok_or(IrError::Stale("value"))?.def {
			ValueDef::OpResult {
				op,
				..
			} => op,
			ValueDef::BlockArg {
				..
			} => ops_in(ir, src).last().ok_or(IrError::Stale("a region of no op"))?,
		};
		let data = ir.op(at).ok_or(IrError::Stale("op"))?;
		(data.frame, data.snapshot, data.loc.clone())
	};
	let into = ir.enclosing_region(visible_at);
	let (region, block) = rw.create_region(owner, kind, &[TypeKnowledge::Unknown])?;
	let arg = rw
		.ir()
		.block(block)
		.and_then(|held| held.args.first().copied())
		.ok_or(IrError::Stale("a region argument"))?;
	let mut copy = Copy {
		from: src,
		into,
		values: FxHashMap::default(),
		rowless: SmallVec::new(),
	};
	for old in stands.document {
		copy.values.insert(*old, arg);
	}
	for old in stands.absent {
		let none = rw.create(
			InsertPoint::End(block),
			OpSpec {
				kind: OpKind::Expr(ExprOp::Literal(Box::new(Value::None))),
				operands: SmallVec::new(),
				results: smallvec![TypeKnowledge::Unknown],
				frame,
				snapshot,
				loc: loc.clone(),
			},
		)?;
		copy.values.insert(*old, result_of(rw.ir(), none)?);
	}
	let copied = copy_value(rw, &mut copy, value, InsertPoint::End(block))?;
	rw.create(
		InsertPoint::End(block),
		OpSpec {
			kind: OpKind::Expr(ExprOp::Yield),
			operands: smallvec![copied],
			results: SmallVec::new(),
			frame,
			snapshot,
			loc,
		},
	)?;
	Ok(region)
}

/// Copies the region `src` whole as a region of `owner`: its kind, its block arguments and every
/// op of its body, in order, each in the frame it held.
///
/// `owner` stands where `visible_at` stands: a value `src` reads that it does not define is
/// visible there, and one that is not is an [`IrError::Invariant`].
pub(super) fn region_copy(
	rw: &mut Rewriter<'_>,
	owner: OpId,
	visible_at: OpId,
	src: RegionId,
) -> Result<(), IrError> {
	let mut copy = Copy {
		from: src,
		into: rw.ir().enclosing_region(visible_at),
		values: FxHashMap::default(),
		rowless: SmallVec::new(),
	};
	copy_region(rw, &mut copy, src, owner)
}

/// Copies the cone of `value`, a `KNN` query vector the region `src` computes, to stand before `at`
/// as [`value_copy`] does, with each block argument of `src`, the row being scanned, read as
/// `$this` where the copy stands, and returns the copy of `value`. The read is left out where no
/// op of the copy takes the row as an operand.
///
/// The vector is evaluated once, with no row in scope and the row being scanned forbidden to it
/// ([`ForbiddenRow`](crate::exec::context::ForbiddenRow)), so a read of that `$this` fails with the
/// vector's refusal; a call's row names, which the call is lowered without, are never read. A
/// closure literal that captures the row by a name is copied to read that name from the frame it
/// is made in instead, as a literal written where no row is in scope does: the frame binds it to
/// the row being scanned, and the closure carries the refusal to an invocation that reads it, so
/// making the closure and passing it along read nothing.
pub(super) fn rowless_value_copy(
	rw: &mut Rewriter<'_>,
	src: RegionId,
	value: ValueId,
	at: OpId,
) -> Result<ValueId, IrError> {
	let args: Vec<ValueId> = rw
		.ir()
		.region(src)
		.and_then(|data| data.blocks.first())
		.and_then(|block| rw.ir().block(*block))
		.map(|block| block.args.to_vec())
		.unwrap_or_default();
	let mut copy = Copy {
		from: src,
		into: rw.ir().enclosing_region(at),
		values: FxHashMap::default(),
		rowless: args.iter().copied().collect(),
	};
	if args.is_empty() || !reads_region_args(rw.ir(), src, value) {
		return copy_value(rw, &mut copy, value, InsertPoint::Before(at));
	}
	let data = rw.ir().op(at).ok_or(IrError::Stale("op"))?;
	let (frame, snapshot, loc) = (data.frame, data.snapshot, data.loc.clone());
	let read = rw.create(
		InsertPoint::Before(at),
		OpSpec {
			kind: OpKind::Expr(ExprOp::FreeParam {
				name: Strand::new("this"),
			}),
			operands: SmallVec::new(),
			results: smallvec![TypeKnowledge::Unknown],
			frame,
			snapshot,
			loc,
		},
	)?;
	let this = result_of(rw.ir(), read)?;
	for arg in args {
		copy.values.insert(arg, this);
	}
	let copied = copy_value(rw, &mut copy, value, InsertPoint::Before(at))?;
	// A read nothing takes would run where it stands and refuse the vector.
	if rw.ir().uses(this).is_empty() {
		rw.erase(read, EliminationReason::DeadPure)?;
	}
	Ok(copied)
}

/// Copies the cone of `value`, which the region `src` defines, to stand before `at`, and returns
/// the copy of `value`.
///
/// Every op of the cone that `src` defines is copied in data-flow order, with the regions it owns;
/// a value defined outside `src` is shared. A clause reads values defined around its statement, so
/// every shared value is visible where `at` stands; one that is not is an [`IrError::Invariant`].
/// The cone must read no block argument of `src`: such a value has no copy outside the region
/// ([`IrError::Stale`]).
pub(super) fn value_copy(
	rw: &mut Rewriter<'_>,
	src: RegionId,
	value: ValueId,
	at: OpId,
) -> Result<ValueId, IrError> {
	let mut copy = Copy {
		from: src,
		into: rw.ir().enclosing_region(at),
		values: FxHashMap::default(),
		rowless: SmallVec::new(),
	};
	copy_value(rw, &mut copy, value, InsertPoint::Before(at))
}

/// Whether the cone of `value` reads a block argument of the region `src`, looking into the
/// regions of the ops of the cone that `src` defines. A cone that does not can be copied out of
/// `src` ([`value_copy`]).
pub(super) fn reads_region_args(ir: &Ir, src: RegionId, value: ValueId) -> bool {
	let args: Vec<ValueId> = ir
		.region(src)
		.and_then(|data| data.blocks.first())
		.and_then(|block| ir.block(*block))
		.map(|block| block.args.to_vec())
		.unwrap_or_default();
	let mut seen = FxHashSet::default();
	let mut pending = vec![value];
	while let Some(at) = pending.pop() {
		if !seen.insert(at) {
			continue;
		}
		if args.contains(&at) {
			return true;
		}
		let Some(ValueDef::OpResult {
			op,
			..
		}) = ir.value(at).map(|data| data.def)
		else {
			continue;
		};
		if !region_of(ir, at).is_some_and(|defined| encloses(ir, src, defined)) {
			continue;
		}
		// The op and every op of the regions it owns, at any depth.
		let mut owners = vec![op];
		while let Some(owner) = owners.pop() {
			let Some(data) = ir.op(owner) else {
				continue;
			};
			pending.extend(data.operands.iter().copied());
			for region in &data.regions {
				owners.extend(ops_in(ir, *region));
			}
		}
	}
	false
}

/// Whether every op of the cone of `value` that the region `src` defines, with the ops of the
/// regions they own at any depth, is an expression op: a cone a conversion can copy, which holds
/// no op the conversion has yet to convert.
pub(super) fn cone_is_expr(ir: &Ir, src: RegionId, value: ValueId) -> bool {
	let mut seen = FxHashSet::default();
	let mut pending = vec![value];
	while let Some(at) = pending.pop() {
		if !seen.insert(at) {
			continue;
		}
		let Some(ValueDef::OpResult {
			op,
			..
		}) = ir.value(at).map(|data| data.def)
		else {
			continue;
		};
		if !region_of(ir, at).is_some_and(|defined| encloses(ir, src, defined)) {
			continue;
		}
		let mut owners = vec![op];
		while let Some(owner) = owners.pop() {
			let Some(data) = ir.op(owner) else {
				continue;
			};
			if !matches!(data.kind, OpKind::Expr(_)) {
				return false;
			}
			pending.extend(data.operands.iter().copied());
			for region in &data.regions {
				owners.extend(ops_in(ir, *region));
			}
		}
	}
	true
}

/// Whether the region `src`, or a region inside it, defines `value`.
pub(super) fn defined_in(ir: &Ir, src: RegionId, value: ValueId) -> bool {
	region_of(ir, value).is_some_and(|defined| encloses(ir, src, defined))
}

/// The single block of `region`.
fn single_block(ir: &Ir, region: RegionId) -> Result<BlockId, IrError> {
	match ir.region(region).map(|data| data.blocks.as_slice()) {
		Some([block]) => Ok(*block),
		_ => Err(IrError::Stale("a region of one block")),
	}
}

/// The terminator of the body of `region`, when it ends in a yield.
fn yield_op(ir: &Ir, region: RegionId) -> Option<OpId> {
	let last = ops_in(ir, region).last()?;
	matches!(ir.op(last)?.kind, OpKind::Expr(ExprOp::Yield)).then_some(last)
}

/// The first result of `op`.
fn result_of(ir: &Ir, op: OpId) -> Result<ValueId, IrError> {
	ir.op(op).and_then(|data| data.results.first().copied()).ok_or(IrError::Stale("result"))
}

/// The region `value` is defined in.
fn region_of(ir: &Ir, value: ValueId) -> Option<RegionId> {
	match ir.value(value)?.def {
		ValueDef::OpResult {
			op,
			..
		} => Some(ir.enclosing_region(op)),
		ValueDef::BlockArg {
			block,
			..
		} => ir.block(block).map(|held| held.parent),
	}
}

/// Whether `outer` is `inner` or a region around it.
fn encloses(ir: &Ir, outer: RegionId, inner: RegionId) -> bool {
	let mut at = inner;
	loop {
		if at == outer {
			return true;
		}
		let Some(owner) = ir.region(at).and_then(|data| data.parent) else {
			return false;
		};
		at = ir.enclosing_region(owner);
	}
}

/// The copy of `value` at `at`, copying its defining op and the cone of what it reads that the
/// source region defines. A value the source region does not define is shared.
fn copy_value(
	rw: &mut Rewriter<'_>,
	copy: &mut Copy,
	value: ValueId,
	at: InsertPoint,
) -> Result<ValueId, IrError> {
	if let Some(held) = copy.values.get(&value) {
		return Ok(*held);
	}
	let ir = rw.ir();
	let defined = region_of(ir, value).ok_or(IrError::Stale("value"))?;
	if !encloses(ir, copy.from, defined) {
		if !encloses(ir, defined, copy.into) {
			return Err(IrError::Invariant {
				what: "access_regions::copy_value: a condition that reads a value its scan cannot see",
			});
		}
		return Ok(value);
	}
	let ValueDef::OpResult {
		op,
		..
	} = ir.value(value).ok_or(IrError::Stale("value"))?.def
	else {
		return Err(IrError::Stale("a block argument the copy does not map"));
	};
	copy_op(rw, copy, op, at)?;
	copy.values.get(&value).copied().ok_or(IrError::Stale("a copied value"))
}

/// The positions among the operands of `data`, an `expr.closure_create` of a rowless copy
/// ([`rowless_value_copy`]), of the captures that are a row of the copy; empty for any other op.
fn rowless_captures(copy: &Copy, data: &OpData) -> SmallVec<[usize; 2]> {
	if copy.rowless.is_empty() || !matches!(&data.kind, OpKind::Expr(ExprOp::ClosureCreate(_))) {
		return SmallVec::new();
	}
	data.operands
		.iter()
		.enumerate()
		.filter(|(_, operand)| copy.rowless.contains(operand))
		.map(|(at, _)| at)
		.collect()
}

/// The positions among the operands of `data`, the op `op` of a rowless copy
/// ([`rowless_value_copy`]), of the row names of an `expr.call` that are a row of the copy and
/// that the call's lowering does not read; empty for any other op. The lowering reads none of
/// them but the first, and that one only where the call stands in a loop's body, which it
/// compares with the loop's element. The copy passes each as an `expr.free_param` of `$parent`
/// made beside the call, which nothing reads either, rather than as the read of the row the copy
/// makes where it stands.
fn rowless_unread_row_names(ir: &Ir, copy: &Copy, op: OpId, data: &OpData) -> SmallVec<[usize; 2]> {
	if copy.rowless.is_empty() {
		return SmallVec::new();
	}
	let OpKind::Expr(ExprOp::Call(call)) = &data.kind else {
		return SmallVec::new();
	};
	let first_row_name = data.operands.len().saturating_sub(usize::from(call.row_names));
	let in_loop = ancestors(ir, op)
		.take_while(|(region, _)| *region != copy.from)
		.any(|(region, _)| ir.region(region).is_some_and(|held| held.kind == RegionKind::Loop));
	let unread_from = if in_loop {
		first_row_name + 1
	} else {
		first_row_name
	};
	data.operands
		.iter()
		.enumerate()
		.skip(unread_from)
		.filter(|(_, operand)| copy.rowless.contains(operand))
		.map(|(at, _)| at)
		.collect()
}

/// An `expr.free_param` of `name`, made at `at` with the frame, snapshot and location of `data`.
fn free_param_before(
	rw: &mut Rewriter<'_>,
	data: &OpData,
	name: &str,
	at: InsertPoint,
) -> Result<ValueId, IrError> {
	let read = rw.create(
		at,
		OpSpec {
			kind: OpKind::Expr(ExprOp::FreeParam {
				name: Strand::new(name),
			}),
			operands: SmallVec::new(),
			results: smallvec![TypeKnowledge::Unknown],
			frame: data.frame,
			snapshot: data.snapshot,
			loc: data.loc.clone(),
		},
	)?;
	result_of(rw.ir(), read)
}

/// Copies `data`, an `expr.closure_create` whose captures at `dropped` are a row of a rowless
/// copy, to `at` without those captures: its body reads each such name from the frame the closure
/// is made in, as an `expr.free_param` at the head of the body.
fn copy_closure_reading_rows_by_name(
	rw: &mut Rewriter<'_>,
	copy: &mut Copy,
	op: OpId,
	data: &OpData,
	dropped: &[usize],
	at: InsertPoint,
) -> Result<OpId, IrError> {
	let OpKind::Expr(ExprOp::ClosureCreate(attrs)) = &data.kind else {
		return Err(IrError::Stale("a closure literal"));
	};
	let mut kept = attrs.as_ref().clone();
	kept.captures = attrs
		.captures
		.iter()
		.enumerate()
		.filter(|(position, _)| !dropped.contains(position))
		.map(|(_, name)| name.clone())
		.collect();
	let mut operands: SmallVec<[ValueId; 4]> = SmallVec::new();
	for (position, operand) in data.operands.iter().enumerate() {
		if !dropped.contains(&position) {
			operands.push(copy_value(rw, copy, *operand, at)?);
		}
	}
	let results: SmallVec<[TypeKnowledge; 2]> = data
		.results
		.iter()
		.map(|result| {
			rw.ir()
				.value(*result)
				.map(|value| value.ty.clone())
				.ok_or(IrError::Stale("result value"))
		})
		.collect::<Result<_, _>>()?;
	let new = rw.copied_from(op, |rw| {
		rw.create(
			at,
			OpSpec {
				kind: OpKind::Expr(ExprOp::ClosureCreate(Box::new(kept))),
				operands,
				results,
				frame: data.frame,
				snapshot: data.snapshot,
				loc: data.loc.clone(),
			},
		)
	})?;
	let made: SmallVec<[ValueId; 2]> =
		rw.ir().op(new).map(|held| held.results.clone()).unwrap_or_default();
	for (old, now) in data.results.iter().zip(made.iter()) {
		copy.values.insert(*old, *now);
	}
	let [body] = data.regions.as_slice() else {
		return Err(IrError::Stale("a closure literal's body"));
	};
	// The body's arguments are the timestamp, the parameters, the captures in operand order and
	// the rows it takes; a dropped capture's argument becomes a read of its name.
	let first_capture = 1 + attrs.params.len();
	let names: Vec<(usize, Strand)> = dropped
		.iter()
		.map(|position| {
			let name = attrs
				.captures
				.get(*position)
				.cloned()
				.ok_or(IrError::Stale("a closure capture's name"))?;
			Ok((first_capture + position, name))
		})
		.collect::<Result<_, IrError>>()?;
	copy_region_reading_by_name(rw, copy, *body, new, &names)?;
	rw.carry_decisions(op, new);
	Ok(new)
}

/// Copies the op `op` to `at`, with the regions it owns.
fn copy_op(
	rw: &mut Rewriter<'_>,
	copy: &mut Copy,
	op: OpId,
	at: InsertPoint,
) -> Result<OpId, IrError> {
	let data = rw.ir().op(op).ok_or(IrError::Stale("op"))?.clone();
	let dropped = rowless_captures(copy, &data);
	if !dropped.is_empty() {
		return copy_closure_reading_rows_by_name(rw, copy, op, &data, &dropped, at);
	}
	let unread = rowless_unread_row_names(rw.ir(), copy, op, &data);
	let mut operands: SmallVec<[ValueId; 4]> = SmallVec::new();
	for (position, operand) in data.operands.iter().enumerate() {
		let copied = match unread.contains(&position) {
			true => rw.copied_from(op, |rw| free_param_before(rw, &data, "parent", at))?,
			false => copy_value(rw, copy, *operand, at)?,
		};
		operands.push(copied);
	}
	let results: SmallVec<[TypeKnowledge; 2]> = data
		.results
		.iter()
		.map(|result| {
			rw.ir()
				.value(*result)
				.map(|value| value.ty.clone())
				.ok_or(IrError::Stale("result value"))
		})
		.collect::<Result<_, _>>()?;
	let new = rw.copied_from(op, |rw| {
		rw.create(
			at,
			OpSpec {
				kind: data.kind.clone(),
				operands,
				results,
				frame: data.frame,
				snapshot: data.snapshot,
				loc: data.loc.clone(),
			},
		)
	})?;
	let made: SmallVec<[ValueId; 2]> =
		rw.ir().op(new).map(|held| held.results.clone()).unwrap_or_default();
	for (old, now) in data.results.iter().zip(made.iter()) {
		copy.values.insert(*old, *now);
	}
	for region in &data.regions {
		copy_region(rw, copy, *region, new)?;
	}
	rw.carry_decisions(op, new);
	Ok(new)
}

/// Copies the region `region` as a region of `owner`: its kind, its block arguments and every op
/// of its body, in order.
fn copy_region(
	rw: &mut Rewriter<'_>,
	copy: &mut Copy,
	region: RegionId,
	owner: OpId,
) -> Result<(), IrError> {
	copy_region_reading_by_name(rw, copy, region, owner, &[])
}

/// [`copy_region`], with each block argument of `region` at a position `by_name` lists left out
/// of the copy's arguments and read instead by an `expr.free_param` of the name it lists, at the
/// head of the copy's block.
fn copy_region_reading_by_name(
	rw: &mut Rewriter<'_>,
	copy: &mut Copy,
	region: RegionId,
	owner: OpId,
	by_name: &[(usize, Strand)],
) -> Result<(), IrError> {
	let ir = rw.ir();
	let kind = ir.region(region).ok_or(IrError::Stale("region"))?.kind;
	let block = single_block(ir, region)?;
	let old_args: SmallVec<[ValueId; 2]> =
		ir.block(block).map(|held| held.args.iter().copied().collect()).unwrap_or_default();
	let named = |position: usize| by_name.iter().find(|(at, _)| *at == position);
	let kept: SmallVec<[ValueId; 2]> = old_args
		.iter()
		.enumerate()
		.filter(|(position, _)| named(*position).is_none())
		.map(|(_, arg)| *arg)
		.collect();
	let types: Vec<TypeKnowledge> = kept
		.iter()
		.map(|arg| ir.value(*arg).map(|value| value.ty.clone()).ok_or(IrError::Stale("value")))
		.collect::<Result<_, _>>()?;
	let body: Vec<OpId> = ops_in(ir, region).collect();
	let frame = rw.ir().op(owner).map(|data| (data.frame, data.snapshot, data.loc.clone()));
	let (_, new_block) = rw.create_region(owner, kind, &types)?;
	let new_args: SmallVec<[ValueId; 2]> = rw
		.ir()
		.block(new_block)
		.map(|held| held.args.iter().copied().collect())
		.unwrap_or_default();
	for (old, now) in kept.iter().zip(new_args.iter()) {
		copy.values.insert(*old, *now);
	}
	if !by_name.is_empty() {
		let (frame, snapshot, loc) = frame.ok_or(IrError::Stale("op"))?;
		for (position, name) in by_name {
			let old = *old_args.get(*position).ok_or(IrError::Stale("a region argument"))?;
			let read = rw.copied_from(owner, |rw| {
				rw.create(
					InsertPoint::End(new_block),
					OpSpec {
						kind: OpKind::Expr(ExprOp::FreeParam {
							name: name.clone(),
						}),
						operands: SmallVec::new(),
						results: smallvec![TypeKnowledge::Unknown],
						frame,
						snapshot,
						loc: loc.clone(),
					},
				)
			})?;
			copy.values.insert(old, result_of(rw.ir(), read)?);
		}
	}
	for member in body {
		copy_op(rw, copy, member, InsertPoint::End(new_block))?;
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;
	use std::sync::Arc;

	use smallvec::smallvec;
	use surrealdb_strand::TableName;

	use super::*;
	use crate::catalog::{HnswParams, Index, IndexDefinition, IndexId};
	use crate::exec::function::FunctionRegistry;
	use crate::exec::ir::core::convert::convert;
	use crate::exec::ir::core::facts::FactCache;
	use crate::exec::ir::core::ir::{IrScope, Walk, WalkOrder};
	use crate::exec::ir::core::location::{LocOrigin, Location};
	use crate::exec::ir::core::rewriter::Provenance;
	use crate::exec::ir::expr::ops::NestedStrategy;
	use crate::exec::ir::iface::catalog::{
		CatalogAnswer, EffectCx, PhysCx, PhysicalCatalog, SemanticCatalog, SourceKey,
	};
	use crate::exec::ir::iface::conversion::PHYSICAL_PHASE;
	use crate::exec::ir::iface::fold::NotYetFolder;
	use crate::exec::ir::iface::frame::FrameTable;
	use crate::exec::ir::iface::ids::{FrameId, SnapshotId};
	use crate::exec::ir::iface::region_kind::{ErrorScope, StatementCommit};
	use crate::exec::ir::logical::ops::{
		AggregateShape, FieldsShape, LogOp, LoopKind, LoopSink, SourceAttrs, SourceOrder,
		SourceRefShape,
	};
	use crate::exec::ir::op_kind::OperandRule;
	use crate::exec::ir::phys::access::{ReadVersion, TableAnswers};
	use crate::exec::ir::phys::ops::PhysOp;
	use crate::exec::ir::phys::registry;
	use crate::expr::Idiom;
	use crate::expr::logical::GuardKind;
	use crate::expr::operator::{BinaryOperator, NearestNeighbor};

	struct NoCatalog;

	impl SemanticCatalog for NoCatalog {}

	struct Held {
		answers: HashMap<SourceKey, Arc<TableAnswers>>,
	}

	impl Held {
		fn of(answers: Vec<TableAnswers>) -> Self {
			Self {
				answers: answers
					.into_iter()
					.map(|answers| {
						((answers.table.clone(), None, ReadVersion::Current), Arc::new(answers))
					})
					.collect(),
			}
		}
	}

	impl PhysicalCatalog for Held {
		fn indexes(&self, table: &TableName) -> CatalogAnswer<Arc<[IndexDefinition]>> {
			match self.answers.values().find(|answers| &answers.table == table) {
				Some(answers) if answers.defined => {
					CatalogAnswer::Found(Arc::clone(&answers.indexes))
				}
				Some(_) => CatalogAnswer::Absent,
				None => CatalogAnswer::NotLoaded,
			}
		}

		fn table_answers(&self, key: &SourceKey) -> CatalogAnswer<Arc<TableAnswers>> {
			match self.answers.get(key) {
				Some(answers) => CatalogAnswer::Found(Arc::clone(answers)),
				None => CatalogAnswer::NotLoaded,
			}
		}
	}

	fn spec(kind: OpKind, operands: &[ValueId], results: usize) -> OpSpec {
		OpSpec {
			kind,
			operands: operands.iter().copied().collect(),
			results: vec![TypeKnowledge::Unknown; results].into_iter().collect(),
			frame: FrameId::new(0),
			snapshot: SnapshotId::new(0),
			loc: Location {
				stmt: 0,
				span: None,
				origin: LocOrigin::Synthesized,
			},
		}
	}

	fn emit(rw: &mut Rewriter<'_>, block: BlockId, kind: OpKind, operands: &[ValueId]) -> ValueId {
		let results = usize::from(!matches!(
			kind,
			OpKind::Expr(ExprOp::Yield) | OpKind::Logical(LogOp::Yield)
		));
		let op = rw
			.create(InsertPoint::End(block), spec(kind, operands, results))
			.expect("an op is created");
		rw.ir().op(op).and_then(|data| data.results.first().copied()).unwrap_or_default()
	}

	fn expr(rw: &mut Rewriter<'_>, block: BlockId, kind: ExprOp, operands: &[ValueId]) -> ValueId {
		emit(rw, block, OpKind::Expr(kind), operands)
	}

	fn table_source(name: &'static str) -> SourceAttrs {
		SourceAttrs {
			source_ref: SourceRefShape::Table(name.into()),
			with: None,
			for_update: false,
			may_be_defined: false,
			may_meet_change: false,
			resolved: false,
		}
	}

	fn hnsw_index(id: u32, name: &str, col: &str) -> IndexDefinition {
		IndexDefinition {
			index_id: IndexId(id),
			name: Strand::from(name),
			table_name: "t".into(),
			cols: vec![col.parse::<Idiom>().expect("an idiom")],
			index: Index::Hnsw(HnswParams {
				dimension: 2,
				distance: crate::catalog::Distance::Euclidean,
				vector_type: crate::catalog::VectorType::F32,
				m: 12,
				m0: 24,
				ml: 0.4.into(),
				ef_construction: 150,
				extend_candidates: false,
				keep_pruned_connections: false,
				use_hashed_vector: false,
			}),
			count_cond: None,
			comment: None,
			prepare_remove: false,
			format_version: 1,
			nulls_not_distinct: false,
		}
	}

	fn declared_shapes_hold(ir: &Ir) {
		ir.walk(ir.top(), WalkOrder::PreOrder, &mut |op| {
			let Some(data) = ir.op(op) else {
				return Walk::Continue;
			};
			let OpKind::Phys(kind) = &data.kind else {
				return Walk::Continue;
			};
			let operands = data.operands.len();
			match kind.arity().operands {
				OperandRule::Exactly(n) => assert_eq!(operands, usize::from(n), "{:?}", kind.tag()),
				OperandRule::AtLeast(n) => assert!(operands >= usize::from(n), "{:?}", kind.tag()),
				OperandRule::Grouped(_) => {}
			}
			assert_eq!(data.results.len(), usize::from(kind.arity().results), "{:?}", kind.tag());
			let held: Vec<RegionKind> = data
				.regions
				.iter()
				.filter_map(|region| ir.region(*region))
				.map(|r| r.kind)
				.collect();
			assert_eq!(held, kind.region_kinds().to_vec(), "the regions of {:?}", kind.tag());
			Walk::Continue
		});
	}

	/// When a permission frame over a KNN source holds a subquery with its own `Source`, `Loop` and
	/// `Aggregate` (including an `ErrorScope`), full physical conversion converts the subquery's
	/// ops ahead of the outer `Source` and copies them into `KnnScan` with the inner ops' own
	/// provenance rather than the outer source's.
	#[tokio::test]
	async fn a_knn_scan_copies_a_permission_subquery_after_converting_it_and_preserves_its_provenance()
	 {
		let mut ir = Ir::new(
			IrScope::Request {
				fragment: None,
			},
			RegionKind::Request,
		);
		let (outer_source, inner_source, inner_loop, grouped_expr) = {
			let mut facts = FactCache::new();
			let top = ir.region(ir.top()).expect("the top region exists").blocks[0];
			let mut rw = Rewriter::new(&mut ir, &mut facts);
			let stmt = rw
				.create(
					InsertPoint::End(top),
					spec(
						OpKind::Logical(LogOp::Stmt {
							commit: StatementCommit::Auto,
							control: None,
						}),
						&[],
						1,
					),
				)
				.expect("the statement is created");
			let (_, block) = rw
				.create_region(
					stmt,
					RegionKind::Statement(StatementCommit::Auto),
					&[TypeKnowledge::Unknown],
				)
				.expect("the statement region is created");
			let outer_source = rw
				.create(
					InsertPoint::End(block),
					spec(OpKind::Logical(LogOp::Source(Box::new(table_source("t")))), &[], 1),
				)
				.expect("the outer source is created");
			let rows = rw.ir().op(outer_source).expect("the outer source exists").results[0];
			let looped = rw
				.create(
					InsertPoint::End(block),
					spec(
						OpKind::Logical(LogOp::Loop {
							kind: LoopKind::Select,
							sink: LoopSink::Output,
							order: SourceOrder::Delivery,
							step: None,
						}),
						&[rows],
						1,
					),
				)
				.expect("the outer loop is created");
			let (_, body) = rw
				.create_region(
					looped,
					RegionKind::Loop,
					&[TypeKnowledge::Unknown, TypeKnowledge::Unknown],
				)
				.expect("the loop body is created");
			let element = rw.ir().block(body).expect("the body exists").args[0];

			let permission = rw
				.create(
					InsertPoint::End(body),
					spec(
						OpKind::Logical(LogOp::PermissionFilter {
							guard: GuardKind::Read,
							computed: None,
						}),
						&[element],
						1,
					),
				)
				.expect("the permission filter is created");
			let (_, perm_block) = rw
				.create_region(permission, RegionKind::PermissionFrame, &[TypeKnowledge::Unknown])
				.expect("the permission frame is created");

			let nested = rw
				.create(
					InsertPoint::End(perm_block),
					spec(OpKind::Expr(ExprOp::Subquery(NestedStrategy::Apply)), &[], 1),
				)
				.expect("the subquery is created");
			let (_, sub_block) = rw
				.create_region(nested, RegionKind::Subquery, &[])
				.expect("the subquery region is created");
			let inner_source = rw
				.create(
					InsertPoint::End(sub_block),
					spec(OpKind::Logical(LogOp::Source(Box::new(table_source("grant")))), &[], 1),
				)
				.expect("the inner source is created");
			let grant_rows = rw.ir().op(inner_source).expect("the inner source exists").results[0];
			let inner_loop = rw
				.create(
					InsertPoint::End(sub_block),
					spec(
						OpKind::Logical(LogOp::Loop {
							kind: LoopKind::Select,
							sink: LoopSink::Output,
							order: SourceOrder::Delivery,
							step: None,
						}),
						&[grant_rows],
						1,
					),
				)
				.expect("the inner loop is created");
			let (_, inner_body) = rw
				.create_region(
					inner_loop,
					RegionKind::Loop,
					&[TypeKnowledge::Unknown, TypeKnowledge::Unknown],
				)
				.expect("the inner loop body is created");
			let elem = rw.ir().block(inner_body).expect("the inner body exists").args[0];
			emit(&mut rw, inner_body, OpKind::Logical(LogOp::Yield), &[elem]);
			let looped_rows = rw.ir().op(inner_loop).expect("the inner loop exists").results[0];

			let inner_agg = rw
				.create(
					InsertPoint::End(sub_block),
					spec(
						OpKind::Logical(LogOp::Aggregate(Box::new(AggregateShape {
							groups: 1,
							fields: FieldsShape::Value {
								alias: None,
							},
							names: Vec::new(),
							first_value: Vec::new(),
						}))),
						&[looped_rows],
						1,
					),
				)
				.expect("the inner aggregate is created");
			let (_, group_key) = rw
				.create_region(
					inner_agg,
					RegionKind::ErrorScope(ErrorScope::ShapeToNone),
					&[TypeKnowledge::Unknown],
				)
				.expect("the group-key error scope is created");
			let grouped_expr = rw
				.create(
					InsertPoint::End(group_key),
					spec(OpKind::Expr(ExprOp::Literal(Box::new(Value::from(1_i64)))), &[], 1),
				)
				.expect("the grouped expression is created");
			let key_val =
				rw.ir().op(grouped_expr).expect("the grouped expression exists").results[0];
			emit(&mut rw, group_key, OpKind::Expr(ExprOp::Yield), &[key_val]);
			let (_, proj) = rw
				.create_region(
					inner_agg,
					RegionKind::Clause(ClauseRole::Projection),
					&[TypeKnowledge::Unknown],
				)
				.expect("the aggregate projection is created");
			let one = expr(&mut rw, proj, ExprOp::Literal(Box::new(Value::from(1_i64))), &[]);
			emit(&mut rw, proj, OpKind::Expr(ExprOp::Yield), &[one]);
			let agg_rows = rw.ir().op(inner_agg).expect("the inner aggregate exists").results[0];
			emit(&mut rw, sub_block, OpKind::Expr(ExprOp::Yield), &[agg_rows]);

			let sub_val = rw.ir().op(nested).expect("the subquery exists").results[0];
			let none = expr(&mut rw, perm_block, ExprOp::Literal(Box::new(Value::None)), &[]);
			let allowed = expr(
				&mut rw,
				perm_block,
				ExprOp::Binary {
					op: BinaryOperator::NotEqual,
				},
				&[sub_val, none],
			);
			emit(&mut rw, perm_block, OpKind::Expr(ExprOp::Yield), &[allowed]);
			let perm_rows =
				rw.ir().op(permission).expect("the permission filter exists").results[0];

			let filter = rw
				.create(
					InsertPoint::End(body),
					spec(OpKind::Logical(LogOp::Filter), &[perm_rows], 1),
				)
				.expect("the filter is created");
			let (_, where_clause) = rw
				.create_region(
					filter,
					RegionKind::Clause(ClauseRole::Where),
					&[TypeKnowledge::Unknown],
				)
				.expect("the where clause is created");
			let judged = rw.ir().block(where_clause).expect("the clause exists").args[0];
			let field = expr(
				&mut rw,
				where_clause,
				ExprOp::Field {
					name: Strand::new("v"),
				},
				&[judged],
			);
			let vector = expr(
				&mut rw,
				where_clause,
				ExprOp::Literal(Box::new(Value::Array(
					vec![Value::from(1.0), Value::from(2.0)].into(),
				))),
				&[],
			);
			let knn = expr(
				&mut rw,
				where_clause,
				ExprOp::Binary {
					op: BinaryOperator::NearestNeighbor(Box::new(NearestNeighbor::Approximate(
						2, 40,
					))),
				},
				&[field, vector],
			);
			emit(&mut rw, where_clause, OpKind::Expr(ExprOp::Yield), &[knn]);
			let filtered = rw.ir().op(filter).expect("the filter exists").results[0];
			emit(&mut rw, body, OpKind::Logical(LogOp::Yield), &[filtered]);
			let output = rw.ir().op(looped).expect("the outer loop exists").results[0];
			emit(&mut rw, block, OpKind::Logical(LogOp::Yield), &[output]);

			(outer_source, inner_source, inner_loop, grouped_expr)
		};

		let held = Held::of(vec![
			TableAnswers::plain("t".into(), true).with_indexes(vec![hnsw_index(1, "hn", "v")]),
			TableAnswers::plain("grant".into(), true),
		]);
		let registry = FunctionRegistry::with_builtins();
		let frames = FrameTable::default();
		let cx = PhysCx {
			effects: EffectCx {
				registry: &registry,
				catalog: &NoCatalog,
				frames: &frames,
			},
			physical: &held,
			config: crate::exec::ir::iface::catalog::default_config(),
		};
		let mut facts = FactCache::new();
		convert(
			&mut ir,
			&mut facts,
			&registry::build().conversion,
			&cx,
			&NotYetFolder,
			&PHYSICAL_PHASE,
		)
		.await
		.expect("full physical conversion succeeds and verifies");
		let top = ir.top();
		crate::exec::ir::phys::pipeline::build(&mut ir, &mut facts, top)
			.expect("pipelines build cleanly over the copied loop");
		crate::exec::ir::phys::pipeline::assign(&ir, &mut facts)
			.expect("pipeline graph assigns cleanly");
		declared_shapes_hold(&ir);

		let mut logical_count = 0usize;
		let mut knn_perm = None;
		ir.walk(ir.top(), WalkOrder::PreOrder, &mut |op| {
			if let Some(data) = ir.op(op) {
				if matches!(data.kind, OpKind::Logical(_)) {
					logical_count += 1;
				}
				if matches!(data.kind, OpKind::Phys(PhysOp::KnnScan(_))) {
					knn_perm = data.regions.first().copied();
				}
			}
			Walk::Continue
		});
		assert_eq!(logical_count, 0);

		let knn_perm = knn_perm.expect("the KNN scan holds its permission frame");
		let mut copied_scans = 0usize;
		let mut copied_loops = 0usize;
		let mut copied_scoped_literals = 0usize;
		ir.walk(knn_perm, WalkOrder::PreOrder, &mut |op| {
			let Some(data) = ir.op(op) else {
				return Walk::Continue;
			};
			assert_ne!(
				data.provenance,
				Provenance::From(smallvec![outer_source]),
				"ops inside the copied permission frame do not inherit the outer source's provenance"
			);
			if let OpKind::Phys(PhysOp::TableScan(attrs)) = &data.kind
				&& attrs.table.as_str() == "grant"
			{
				assert_eq!(data.provenance, Provenance::From(smallvec![inner_source]));
				copied_scans += 1;
			} else if matches!(data.kind, OpKind::Phys(PhysOp::Loop { .. })) {
				assert_eq!(data.provenance, Provenance::From(smallvec![inner_loop]));
				copied_loops += 1;
			} else if matches!(data.kind, OpKind::Phys(PhysOp::Aggregate(_))) {
				let scope_region = data.regions[0];
				for scoped_op in ops_in(&ir, scope_region) {
					let scoped_data = ir.op(scoped_op).expect("the scoped op exists");
					if matches!(scoped_data.kind, OpKind::Expr(ExprOp::Literal(_))) {
						assert_eq!(
							scoped_data.provenance,
							Provenance::From(smallvec![grouped_expr])
						);
						copied_scoped_literals += 1;
					}
				}
			}
			Walk::Continue
		});
		assert_eq!(copied_scans, 1);
		assert_eq!(copied_loops, 1);
		assert_eq!(copied_scoped_literals, 1);
	}

	#[cfg(feature = "kv-mem")]
	#[tokio::test]
	async fn record_user_knn_queries_with_subquery_permissions_plan_to_physical() {
		use crate::dbs::capabilities::Capabilities;
		use crate::dbs::{Options, Session};
		use crate::exec::config::ExecConfig;
		use crate::exec::ir::iface::catalog::BackendCaps;
		use crate::exec::ir::iface::conversion::Phase;
		use crate::exec::ir::{PlanningInput, RequestInput, RequestStatement, plan_request};
		use crate::exec::operators::test_util::TestDb;
		use crate::exec::planner::Planner;
		use crate::exec::vm::PlanSession;
		use crate::kvs::TransactionType;

		let setup = "
			DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
			DEFINE ACCESS account ON DATABASE TYPE RECORD SIGNIN (SELECT * FROM user WHERE name = $name);
			DEFINE TABLE grant SCHEMALESS PERMISSIONS FULL;
			CREATE user:alice SET name = 'alice';
			CREATE grant:1 SET owner = user:alice, tag = 'open';

			DEFINE TABLE item SCHEMALESS PERMISSIONS FOR select WHERE (SELECT VALUE id FROM grant LIMIT 1) != NONE;
			DEFINE INDEX item_vector ON item FIELDS vector HNSW DIMENSION 3 DIST COSINE;
			CREATE item:1 SET tag = 'open', vector = [1.0, 0.0, 0.0];

			DEFINE TABLE item_grouped SCHEMALESS PERMISSIONS FOR select WHERE ((SELECT count() AS c FROM grant WHERE owner = $auth.id AND tag = $parent.tag GROUP ALL)[0].c ?? 0) > 0;
			DEFINE INDEX item_grouped_vector ON item_grouped FIELDS vector HNSW DIMENSION 3 DIST COSINE;
			CREATE item_grouped:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
			CREATE item_grouped:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

			DEFINE TABLE item_nested SCHEMALESS PERMISSIONS FOR select WHERE (SELECT VALUE id FROM grant WHERE owner IN (SELECT VALUE id FROM user WHERE id = $auth.id) AND tag = $parent.tag LIMIT 1)[0] != NONE;
			DEFINE INDEX item_nested_vector ON item_nested FIELDS vector HNSW DIMENSION 3 DIST COSINE;
			CREATE item_nested:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
			CREATE item_nested:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

			DEFINE TABLE item_prefilter SCHEMALESS PERMISSIONS FOR select WHERE tier = 1 AND (SELECT VALUE id FROM grant WHERE owner = $auth.id AND tag = $parent.tag LIMIT 1)[0] != NONE;
			DEFINE FIELD tier ON item_prefilter TYPE int;
			DEFINE FIELD flag ON item_prefilter TYPE bool;
			DEFINE INDEX item_prefilter_tier ON item_prefilter FIELDS tier;
			DEFINE INDEX item_prefilter_flag ON item_prefilter FIELDS flag;
			DEFINE INDEX item_prefilter_vector ON item_prefilter FIELDS vector HNSW DIMENSION 3 DIST COSINE;
			CREATE item_prefilter:1 SET tier = 1, flag = true, tag = 'secret', note = 'keep', vector = [1.0, 0.0, 0.0];
			CREATE item_prefilter:2 SET tier = 1, flag = true, tag = 'open', note = 'keep', vector = [0.9, 0.1, 0.0];
		";
		let db = TestDb::new_with_auth(setup).await;
		let record = Session::for_record(
			"test",
			"test",
			"account",
			surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new("user", "alice")),
		);

		let plan_as_record = |sql: &str| {
			let db = &db;
			let record = &record;
			let sql = sql.to_owned();
			async move {
				let ctx = db.exec_ctx_as(record, TransactionType::Read).await;
				let txn = ctx.try_txn().expect("a transaction");
				let planner = Planner::with_txn(
					ctx.ctx(),
					ctx.function_registry(),
					txn,
					Some("test".to_owned()),
					Some("test".to_owned()),
				)
				.with_auth(Arc::clone(&ctx.root().auth))
				.trusting_index_shapes(true)
				.at_request_root()
				.inlining_stages();
				let mut opt = Options::new(&ExecConfig::default()).with_perms(true);
				opt.set_ns(Some("test".into()));
				opt.set_db(Some("test".into()));
				let opt = opt.with_auth(Arc::clone(&ctx.root().auth));
				let plan_session = PlanSession::new(
					opt,
					ctx.ctx().shared_value("session").cloned().unwrap_or_default(),
				);
				let parsed = crate::syn::parse(&sql).expect("the request parses").expressions;
				let mut resolved = Vec::new();
				for statement in &parsed {
					if let surrealdb_expr::parser::TopLevelExpr::Expr(expr) = statement {
						let op = crate::expr::logical::lower(expr.clone()).expect("lowers");
						resolved.push(Some(planner.bind(op).await.expect("binds")));
					} else {
						resolved.push(None);
					}
				}
				let statements: Vec<RequestStatement<'_>> = parsed
					.iter()
					.zip(&resolved)
					.map(|(ast, logical)| match logical {
						Some(op) => RequestStatement::Logical(op),
						None => RequestStatement::Ast(ast),
					})
					.collect();
				let input = RequestInput::request(
					&statements,
					IrScope::Request {
						fragment: None,
					},
				);
				let planning = PlanningInput {
					planner: &planner,
					capabilities: Arc::new(Capabilities::all()),
					backend: BackendCaps::default(),
					held: Vec::new(),
					session: &plan_session,
				};
				plan_request(&input, &planning).await.expect("the request plans")
			}
		};

		for (sql, per_row_perm, expected_id) in [
			(
				"SELECT VALUE id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0]",
				false,
				("item", 1_i64),
			),
			(
				"SELECT VALUE id FROM item_grouped WHERE vector <|2,10|> [1.0, 0.0, 0.0]",
				true,
				("item_grouped", 2_i64),
			),
			(
				"SELECT VALUE id FROM item_nested WHERE vector <|2,10|> [1.0, 0.0, 0.0]",
				true,
				("item_nested", 2_i64),
			),
			(
				"SELECT VALUE id FROM item_prefilter WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND flag = true AND note != 'skip'",
				true,
				("item_prefilter", 2_i64),
			),
			(
				"RETURN (SELECT VALUE id FROM item_nested WHERE vector <|2,10|> [1.0, 0.0, 0.0])",
				true,
				("item_nested", 2_i64),
			),
		] {
			let planned = plan_as_record(sql).await;
			assert_eq!(planned.ir.phase(), Phase::Physical, "{sql}");
			let mut knn_scans = 0usize;
			planned.ir.walk(planned.ir.top(), WalkOrder::PreOrder, &mut |op| {
				if let Some(data) = planned.ir.op(op)
					&& let OpKind::Phys(PhysOp::KnnScan(attrs)) = &data.kind
				{
					if per_row_perm {
						assert!(
							attrs.filter.as_ref().is_some_and(|f| !f.permissions.is_empty()),
							"KNN scan carries the record user's permission frame: {sql}"
						);
					}
					knn_scans += 1;
				}
				Walk::Continue
			});
			assert_eq!(knn_scans, 1, "{sql}");

			let executed = db.datastore().execute(sql, &record, None).await.expect("executes");
			let got = executed[0].result.as_ref().unwrap_or_else(|e| panic!("{sql}: {e:?}"));
			let expected = surrealdb_types::Value::Array(
				vec![surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new(
					expected_id.0,
					expected_id.1,
				))]
				.into(),
			);
			assert_eq!(got, &expected, "{sql}");
		}

		for live_sql in [
			"LIVE SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0]",
			"LIVE SELECT id FROM item_nested WHERE vector <|2,10|> [1.0, 0.0, 0.0]",
		] {
			let planned_live = plan_as_record(live_sql).await;
			assert_eq!(planned_live.ir.phase(), Phase::Physical, "{live_sql}");
		}
	}
}
