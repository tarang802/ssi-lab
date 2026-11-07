from hypothesis import strategies as st

from ssilab.schedules import OpSpec, build

op_specs = st.builds(
    OpSpec,
    kind=st.sampled_from(["get", "get", "put", "put", "scan"]),
    arg=st.integers(min_value=0, max_value=7),
)


@st.composite
def schedules(draw, min_txns=2, max_txns=4, max_ops=4):
    programs = draw(
        st.lists(st.lists(op_specs, min_size=1, max_size=max_ops), min_size=min_txns, max_size=max_txns)
    )
    tokens = [i for i, p in enumerate(programs) for _ in range(len(p) + 2)]
    interleaving = draw(st.permutations(tokens))
    return build(programs, list(interleaving))
