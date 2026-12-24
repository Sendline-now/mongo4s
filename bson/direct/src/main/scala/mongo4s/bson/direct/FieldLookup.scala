package mongo4s.bson.direct

private[direct] final class FieldLookup(labels: Array[String], notStored: Array[Boolean]):

  private val mask  = FieldLookup.tableSize(labels.length) - 1
  private val keys  = new Array[String](mask + 1)
  private val slots = new Array[Int](mask + 1)

  locally {
    var i = 0

    while i < labels.length
    do
      if !notStored(i)
      then put(labels(i), i)

      i += 1
    end while
  }

  private val following: Array[Int] =
    val next = new Array[Int](labels.length + 1)
    var i    = labels.length
    next(i) = labels.length

    while i > 0
    do
      i -= 1
      next(i) = if !notStored(i) && find(labels(i)) == i then i else next(i + 1)

    next
  end following

  def indexOf(name: String, expected: Int): Int =
    val guess = following(expected)

    if guess < labels.length && labels(guess).equals(name)
    then guess
    else find(name)
  end indexOf

  private def put(name: String, index: Int): Unit =
    var slot = FieldLookup.spread(name.hashCode) & mask

    while keys(slot) != null && !keys(slot).equals(name)
    do slot = (slot + 1) & mask

    keys(slot) = name
    slots(slot) = index
  end put

  private def find(name: String): Int =
    var slot  = FieldLookup.spread(name.hashCode) & mask
    var found = -1
    var key   = keys(slot)

    while key != null
    do
      if key.equals(name)
      then
        found = slots(slot)
        key = null
      else
        slot = (slot + 1) & mask
        key = keys(slot)
    end while

    found
  end find

private[direct] object FieldLookup:

  private def spread(hash: Int): Int = hash ^ (hash >>> 16)

  private def tableSize(fields: Int): Int =
    var size = 2

    while size < fields * 2
    do size <<= 1

    size
  end tableSize
